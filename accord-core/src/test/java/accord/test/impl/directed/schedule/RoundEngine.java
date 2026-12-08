package accord.test.impl.directed.schedule;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.test.impl.directed.Choice;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.topology.Shard;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.DROP;
import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.Choice.Verb.RUN;
import static accord.test.impl.directed.Choice.Verb.TIMEOUT;

/**
 * The interleaving model's engine (plans/tracks/R-interleaving.md): no positions for
 * messages; time advances by round events, in the order rounds are sent. At a round's event the engine resolves its
 * cut per shard (a protocol level, {@link Levels}, filled by a keyed rank), its other recipients' fate (DELIVER joins
 * the pending set, aged by the event; DROP and FAIL are taken now), and the order of the cut's deliveries (its order
 * seed); the window so decided is then enacted, one delivery per decision, before the next event. Pending messages
 * are delivered by the liveness rules (section 6): the oldest that a waiter needs, then the oldest of any.
 * <p>
 * Step 2 of R's plan (the skeleton): every mode NONE (no catch-up or composition), replies IMMEDIATE, recoveries
 * started once their transaction's PreAccept has been sent; crash and node-fault genes are inert (counted), until
 * their anchors (step 6). The prelude (crash and isolation enforcement, yielded timeouts, start bookkeeping) and the
 * liveness tail (timeouts, progress log runs, the clock) are the positions model's ({@link ScheduleDirector}).
 */
public class RoundEngine extends ScheduleDirector
{
    /** a round's event: queued when the round is first seen, opened in that order */
    static final class Event
    {
        final Round round;
        final long index;
        Event(Round round, long index) { this.round = round; this.index = index; }
    }

    /** one decided action of the open window */
    static final class Action
    {
        final InFlight message;
        final Choice.Verb verb;
        final String category;
        /** for a slow mark (R-gaps.md G3): the awaited reply to mark, and its round's tally (marks left, no-ops) and count prefix */
        @Nullable accord.test.impl.directed.DirectedNetwork.AwaitingReply awaiting;
        @Nullable int[] tally;
        @Nullable String tag;
        Action(InFlight message, Choice.Verb verb, String category) { this.message = message; this.verb = verb; this.category = category; }
    }

    final Map<Round, Event> events = new IdentityHashMap<>();
    /** (measurement, the late-delivery screen) a round's recipients outside its cut of fate DELIVER, and the number of the event it opened at */
    static final class LateTrack
    {
        final Round round;
        final Set<Id> deliver;
        final long at;
        /** for a coordinator's PreAccept whose reach at its event left a slow quorum unaware in some shard: that shard (else null) */
        @Nullable Shard narrow;
        LateTrack(Round round, Set<Id> deliver, long at) { this.round = round; this.deliver = deliver; this.at = at; }
    }
    final List<LateTrack> lateTracks = new ArrayList<>();

    /**
     * Under {@link Schedule.Late#SEQUENCE}: a round's delivery sequence as it is enacted (A-control.md Design "Late
     * messages"): its late messages held pending with their rest fates, its segments, the next one and its slot (the
     * opened event it is due at), and the event the previous one fired at. A reply sequence holds the round's
     * deferred replies (one rest segment, DELIVER).
     */
    static final class Seq
    {
        final Round round;
        final String key;
        final Schedule.RoundGenes genes;
        final List<Schedule.Segment> segments;
        final boolean replies;
        final Map<InFlight, Schedule.Fate> held = new LinkedHashMap<>();
        int next;
        long due, prevAt;
        boolean delivered;
        /** the order the sequence was added in (ties of {@link #due}) */
        long order;
        Seq(Round round, String key, Schedule.RoundGenes genes, List<Schedule.Segment> segments, boolean replies) { this.round = round; this.key = key; this.genes = genes; this.segments = segments; this.replies = replies; }
    }
    /** the live sequences, in the order added */
    final Set<Seq> seqs = new java.util.LinkedHashSet<>();
    /** the live sequences by slot (due, then the order added: R-tail.md section 4's queue of held segments) */
    private final java.util.TreeSet<Seq> seqsByDue = new java.util.TreeSet<>((a, b) -> a.due != b.due ? Long.compare(a.due, b.due) : Long.compare(a.order, b.order));
    private long seqsAdded;

    private void addSeq(Seq q)
    {
        q.order = seqsAdded++;
        seqs.add(q);
        seqsByDue.add(q);
    }
    /** under seqHeadRank, each round's cut ranking (members in rank order, shard after shard) */
    private final Map<Round, List<Id>> cutRankOf = new IdentityHashMap<>();
    /** the messages in flight at this decision */
    private Set<InFlight> inFlightSet = Collections.emptySet();
    final Map<InFlight, Seq> seqOf = new IdentityHashMap<>();
    final Map<Round, Seq> replySeqOf = new IdentityHashMap<>();
    final Map<Round, Integer> replySeqCount = new IdentityHashMap<>();
    /** the run's horizon in round events (see {@link Schedule#lateHorizonPerFlow}), set as the first event opens */
    long horizon = -1;

    private boolean sequences() { return schedule.late == Schedule.Late.SEQUENCE; }

    /** under SEQUENCE and seqFate=TOTAL (R-tail.md P5): a message a sequence holds, which no liveness rule releases */
    private boolean totalHeld(InFlight m)
    {
        return schedule.seqFate == Schedule.SeqFate.TOTAL && seqOf.containsKey(m);
    }

    /** the slot of the sequence's next segment: uniform over the round events left after the previous one (estimated) */
    private void schedule(Seq q)
    {
        boolean live = seqsByDue.remove(q);
        reschedule(q);
        if (live) seqsByDue.add(q);
    }

    private void reschedule(Seq q)
    {
        long left = Math.max(horizon - q.prevAt, queue.size() + 1);
        q.due = q.prevAt + 1 + (long) Math.floor(q.segments.get(q.next).u * left);
    }

    /**
     * Enact the sequence's next segment (and, while those are no-ops, the ones after it): a further cut tops up the
     * round's reach in each shard to its level (its held messages ranked by the round's mode seed, electors only for
     * an elector level); the rest gives each held message still pending its fate (DROP registers its timeout).
     * @return the actions, in rank order
     */
    private List<Action> fire(Seq q, String how)
    {
        List<Action> actions = new ArrayList<>();
        Levels.RoundKind kind = q.round.roundKind;
        String prefix = "levels seq " + (q.replies ? "replies" : abbreviation(q.round.kind)) + ' ';
        while (q.next < q.segments.size() && actions.isEmpty())
        {
            Schedule.Segment segment = q.segments.get(q.next++);
            List<InFlight> pending = new ArrayList<>();
            for (InFlight m : q.held.keySet()) if (pendingSet.containsKey(m) && inFlightSet.contains(m)) pending.add(m);
            pending.sort((a, b) -> Long.compare(mixKey(q.genes.modeSeed ^ a.dst().id), mixKey(q.genes.modeSeed ^ b.dst().id)));
            List<Id> rank = schedule.seqHeadRank && !q.replies ? cutRankOf.get(q.round) : null;
            if (rank != null)
                pending.sort(java.util.Comparator.comparingInt(m -> { int i = rank.indexOf(m.dst()); return i < 0 ? Integer.MAX_VALUE : i; }));
            if (segment.level == null)
            {
                boolean lost = false, dropSuperseded = false;
                if (!q.replies && schedule.restSupersededDrop > 0 && !pending.isEmpty())
                {
                    // (a superseded remainder: the round's flow has moved on; rule B's drop, else the fate)
                    if (parts.latestOf(q.round.flow) != q.round)
                    {
                        dropSuperseded = unit(mixKey(q.genes.modeSeed ^ mixKey(q.key.hashCode()) ^ 0x5E5L)) < schedule.restSupersededDrop;
                        counts.merge(prefix + "rest superseded " + (dropSuperseded ? "drop" : "fate"), 1, Integer::sum);
                    }
                }
                for (InFlight m : pending)
                {
                    Schedule.Fate fate = q.held.get(m);
                    pendingSet.remove(m);
                    if (dropSuperseded) { actions.add(new Action(m, DROP, "levels superseded drop")); lost = true; continue; }
                    switch (fate)
                    {
                        case DELIVER: actions.add(new Action(m, DELIVER, "levels seq " + how)); break;
                        case DROP: actions.add(new Action(m, DROP, "levels fate drop")); registerTimeout(q.round, q.key, q.genes, m); lost = true; break;
                        case FAIL: actions.add(new Action(m, FAIL, "levels fate fail")); lost = true; break;
                    }
                }
                counts.merge(prefix + "rest " + how + (pending.isEmpty() ? " no-op" : ""), 1, Integer::sum);
                q.round.notes.add((q.replies ? "reply " : "") + "seg rest " + how + (dropSuperseded ? " superseded-drop" : "") + " " + pending.size());
                if (!q.replies && !pending.isEmpty()) counts.merge("levels seq outcome " + (lost && (q.delivered || pending.size() < q.held.size()) ? "mixed" : "uniform"), 1, Integer::sum);
                break;
            }
            String label = Roles.labelOf(q.round);
            int op = label == null ? -1 : opOf(label);
            List<Shard> shards = op < 0 ? null : context.shards(op);
            accord.primitives.TxnId txnId = op < 0 ? null : context.txnId(op);
            int shardCount = shards == null || shards.isEmpty() ? 1 : shards.size();
            for (int si = 0 ; si < shardCount ; ++si)
            {
                Shard shard = shards == null || shards.isEmpty() ? null : shards.get(si);
                int target;
                boolean electors = false;
                if (shard == null) target = segment.level == Levels.Level.ALL ? Integer.MAX_VALUE : 1;
                else
                {
                    Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
                    Levels.Level effective = segment.level;
                    target = Levels.reach(effective, kind, params);
                    while (target == Levels.VOID && Levels.REACH.index(effective) > 0)
                    {
                        effective = Levels.REACH.at(Levels.REACH.index(effective) - 1);
                        target = Levels.reach(effective, kind, params);
                    }
                    electors = Levels.electorsOnly(effective);
                }
                int have = 0;
                if (shard != null)
                    for (Id id : shard.nodes)
                        if ((!electors || shard.isInFastPath(id)) && (q.replies ? q.round.replyDelivered.containsKey(id) : Roles.witness(q.round, id))) ++have;
                for (InFlight m : pending)
                {
                    if (have >= target) break;
                    Id id = q.replies ? m.src() : m.dst();
                    if (shard != null && (!shard.contains(id) || (electors && !shard.isInFastPath(id)))) continue;
                    if (!pendingSet.containsKey(m)) continue;
                    pendingSet.remove(m);
                    actions.add(new Action(m, DELIVER, "levels seq " + how));
                    ++have;
                }
            }
            counts.merge(prefix + segment.level + ' ' + how + (actions.isEmpty() ? " no-op" : ""), 1, Integer::sum);
            q.round.notes.add((q.replies ? "reply " : "") + "seg " + segment.level + ' ' + how + ' ' + actions.size());
        }
        if (!actions.isEmpty()) q.delivered |= actions.stream().anyMatch(a -> a.verb == DELIVER);
        q.prevAt = slotClock();
        if (q.next < q.segments.size()) schedule(q);
        else
        {
            seqs.remove(q);
            seqsByDue.remove(q);
            for (InFlight m : q.held.keySet()) seqOf.remove(m, q);
        }
        return actions;
    }

    /** the due segments as an event opens: their deliveries placed before the event's cut or with it (keyed), in slot order */
    private void arrivals(List<Action> before, List<Action> with)
    {
        List<Seq> due = new ArrayList<>();
        for (Seq q : seqsByDue) { if (q.due > slotClock()) break; due.add(q); }
        for (Seq q : due)
        {
            for (Action a : fire(q, "at slot"))
            {
                if (a.verb != DELIVER) { window.add(a); continue; }
                boolean isBefore = unit(mixKey(q.genes.modeSeed ^ mixKey(q.key.hashCode()) ^ a.message.dst().id ^ a.message.src().id * 31 ^ 0xBEF2L)) < schedule.placeBeforeChance;
                (isBefore ? before : with).add(a);
            }
        }
    }

    /**
     * Under {@link Schedule#seqOlderFirst}: the held requests of earlier rounds of the opened round's transaction, by
     * other flows, to members of its cut (fate DELIVER, the earlier round still its flow's latest) are delivered
     * before the event's deliveries, each at the keyed chance (counted {@code levels seq older first <kind>:
     * delivered|kept})
     */
    private void olderFirst(Round round, Set<Id> cut, List<Action> before)
    {
        String label = Roles.labelOf(round);
        if (label == null) return;
        for (Seq q : seqs)
        {
            if (q.replies || q.round.flow == round.flow || q.round.sentAt >= round.sentAt || !label.equals(Roles.labelOf(q.round))) continue;
            Round latest = null;
            for (Map.Entry<InFlight, Schedule.Fate> e : q.held.entrySet())
            {
                InFlight m = e.getKey();
                if (e.getValue() != Schedule.Fate.DELIVER || !cut.contains(m.dst()) || !pendingSet.containsKey(m) || !inFlightSet.contains(m) || holding(m)) continue;
                if (latest == null)
                {
                    latest = parts.latestOf(q.round.flow);
                    if (latest != q.round) break;
                }
                boolean first = unit(mixKey(q.genes.modeSeed ^ mixKey(q.key.hashCode()) ^ m.dst().id * 0x9E3779B97F4A7C15L ^ 0x01DEF1L)) < schedule.seqOlderFirst;
                counts.merge("levels seq older first " + abbreviation(q.round.kind) + (first ? ": delivered" : ": kept"), 1, Integer::sum);
                if (!first) continue;
                pendingSet.remove(m);
                before.add(new Action(m, DELIVER, "levels seq older first"));
            }
        }
    }

    /**
     * a liveness rule's release of a held message brings its sequence's next segment forward (counted by the rule);
     * @return true if that enacted something (now at the window's head), false if the message is not held
     */
    private boolean early(InFlight release, String rule)
    {
        Seq q = seqOf.get(release);
        if (q == null) return false;
        if (rule.equals("at quiescence") || rule.equals("drain"))
        {
            // (the first in slot order, ties by the order added, that is due before it and holds messages)
            for (Seq other : seqsByDue)
            {
                if (other.due >= q.due) break;
                if (heldPending(other)) { q = other; break; }
            }
        }
        List<Action> actions = fire(q, rule);
        if (actions.isEmpty()) return false;
        List<Action> rest = new ArrayList<>(window);
        window.clear();
        window.addAll(actions);
        window.addAll(rest);
        return true;
    }

    private boolean heldPending(Seq q)
    {
        for (InFlight m : q.held.keySet()) if (pendingSet.containsKey(m)) return true;
        return false;
    }

    /** under SEQUENCE, a deferred reply joins its round's reply sequence (a new one once the previous has fired) */
    private void holdReply(InFlight reply)
    {
        Round round = parts.round(reply);
        if (round == null) return;
        Seq q = replySeqOf.get(round);
        if (q == null || q.next >= q.segments.size())
        {
            int k = replySeqCount.merge(round, 1, Integer::sum);
            String key = keyOf(round);
            float u = (float) unit(mixKey(schedule.levelsSeed ^ mixKey(("rseq:" + key).hashCode()) ^ k));
            q = new Seq(round, key, genesOf(key, round.roundKind), List.of(new Schedule.Segment(null, u)), true);
            q.prevAt = slotClock();
            schedule(q);
            replySeqOf.put(round, q);
            addSeq(q);
        }
        q.held.put(reply, Schedule.Fate.DELIVER);
        seqOf.put(reply, q);
    }
    private boolean endSeen;

    /**
     * (measurement, R-tail.md P3) once, as the work completes under SEQUENCE: the events opened against the horizon,
     * and the sequences still holding messages with their next slot past the events opened (drained, for the
     * protocol lost), by how far past (in events, and against the horizon); counted {@code levels late end ...}
     */
    private void endStats()
    {
        endSeen = true;
        if (horizon <= 0) return;
        double at = (double) openedEvents / horizon;
        counts.merge("levels late end opened/horizon " + (at < 0.5 ? "<0.5" : at < 0.75 ? "0.5-0.75" : at < 1 ? "0.75-1" : at < 1.25 ? "1-1.25" : ">=1.25"), 1, Integer::sum);
        for (Seq q : seqsByDue)
        {
            if (!heldPending(q)) continue;
            long past = q.due - slotClock();
            counts.merge("levels late end held " + (q.replies ? "replies" : abbreviation(q.round.kind)) + (q.next < q.segments.size() && q.segments.get(q.next).level == null ? " rest" : " cut"), 1, Integer::sum);
            counts.merge("levels late end held past " + (past <= 0 ? "0 (due)" : past <= 5 ? "1-5" : past <= 20 ? "6-20" : past <= 50 ? "21-50" : ">50") + " events", 1, Integer::sum);
            counts.merge("levels late end held slot " + (q.due <= horizon ? "within" : "past") + " horizon", 1, Integer::sum);
        }
    }

    /** (measurement) the simulation call of the latest liveness-tail decision */
    long lastTailDecision = -2;

    /** under homeRuns=GENES, the liveness tail's decisions (the scheduled Home runs' clock counts them with the round events opened) */
    long homeTailTicks;

    /** the clock of scheduled Home runs' slots (homeRuns=GENES): round events opened and the liveness tail's decisions */
    long homeClock()
    {
        return openedEvents + homeTailTicks;
    }

    /**
     * homeRuns=GENES (R-tail.md P2; see {@link Schedule.HomeRuns}): draws each planned transaction's next scheduled
     * Home run as its Home entries appear (keyed by its label and the run's number), and runs the first whose slot has
     * come, at the node its placement role picks among the reachable nodes holding its entry
     */
    private @Nullable Decision homeRun(Choices choices)
    {
        Map<Integer, List<DirectedSimulation.ProgressLogChoice>> byOp = null;
        for (DirectedSimulation.ProgressLogChoice run : choices.progressLog)
        {
            if (run.runKind != accord.impl.progresslog.TxnStateKind.Home || isolated.containsKey(run.node())) continue;
            int op = opOfTxnId(run.txnId);
            if (op < 0) continue;
            if (byOp == null) byOp = new java.util.TreeMap<>();
            byOp.computeIfAbsent(op, k -> new ArrayList<>()).add(run);
        }
        if (byOp == null) return null;
        long now = homeClock();
        for (Map.Entry<Integer, List<DirectedSimulation.ProgressLogChoice>> e : byOp.entrySet())
        {
            int op = e.getKey();
            long[] g = homeGenes.computeIfAbsent(op, k -> new long[] { -1, 0 });
            if (g[0] == Long.MAX_VALUE) continue;
            long h = mixKey(schedule.levelsSeed ^ mixKey(("home:T" + op + ':' + g[1]).hashCode()) ^ 0x40AE5L);
            if (g[0] < 0)
            {
                if (g[1] >= schedule.homeRunMax || unit(mixKey(h + 1)) >= schedule.homeRunChance)
                {
                    g[0] = Long.MAX_VALUE;
                    counts.merge("levels home gene none after " + g[1], 1, Integer::sum);
                    continue;
                }
                g[0] = now + (long) (unit(mixKey(h + 2)) * schedule.homeRunSpread);
                counts.merge("levels home gene drawn", 1, Integer::sum);
            }
            if (g[0] > now) continue;
            List<Id> holders = new ArrayList<>();
            for (DirectedSimulation.ProgressLogChoice run : e.getValue()) if (!holders.contains(run.node())) holders.add(run.node());
            Roles.Role role = Roles.PLACEMENT.values()[pick(schedule.homePlaceWeights, unit(mixKey(h + 3)))];
            String[] outcome = new String[1];
            Id at = starts.homeNode(op, role, mixKey(h + 4), holders, outcome);
            if (at == null)
            {
                // (void, and every holder is X's coordinator under placeCoord=LOW or a key-sharing coordinator under
                //  placeAway: this run is not taken; the next is drawn)
                g[0] = -1;
                ++g[1];
                counts.merge("levels home run " + outcome[0] + " at coordinators only: not taken", 1, Integer::sum);
                continue;
            }
            DirectedSimulation.ProgressLogChoice chosen = null;
            for (DirectedSimulation.ProgressLogChoice run : e.getValue()) if (run.node().equals(at)) { chosen = run; break; }
            g[0] = -1;
            ++g[1];
            homeOrigin.put(at + ":" + op, "scheduled");
            counts.merge("levels home run " + outcome[0], 1, Integer::sum);
            counts.merge("levels home run at " + (keySharingCoordinators(op).contains(at) ? at.equals(context.coordinator(op)) ? "X's coordinator" : "a coordinator" : "another node"), 1, Integer::sum);
            return count(Decision.of(chosen, RUN, "levels home run"));
        }
        return null;
    }

    /** the round events opened (with requests in flight) */
    long openedEvents;
    /** under seqClock=TAIL, the liveness tail's decisions (R-tail.md P3; else 0) */
    long tailTicks;

    /** under idle=JUMP, the clocks' jumps to the earliest scheduled slot left (else 0): the slot clock's and the event clock's (timeouts) */
    long idleTicks, idleEvents;

    /** the clock of SEQUENCE's slots: the round events opened, under seqClock=TAIL the tail's decisions too, and under idle=JUMP its jumps */
    private long slotClock()
    {
        return openedEvents + tailTicks + idleTicks;
    }

    /** the clock of registered coordinator timeouts (G6): the round events registered, and under idle=JUMP its jumps */
    private long timeClock()
    {
        return eventCount + idleEvents;
    }

    /** @return the earliest due sequence that holds messages still pending (null if none) */
    private @Nullable Seq earliestHolding()
    {
        for (Seq q : seqsByDue) if (heldPending(q)) return q;
        return null;
    }

    /**
     * under idle=JUMP, when nothing scheduled can proceed: the clocks jump to the earliest scheduled slot left, a
     * segment holding messages or a registered timeout still awaited by a node not isolated (ties: the segment), by
     * the same number of ticks; the segments then due fire, in slot order, at the window's head (counted {@code at idle
     * jump}), and a due timeout fires at the next decision (step 1a')
     * @return true if that enacted something, or made a timeout due
     */
    private boolean idleJump(Choices choices)
    {
        Seq first = sequences() ? earliestHolding() : null;
        DueTimeout timeout = null;
        for (DueTimeout t : timeoutsDue)
        {
            if (!choices.awaitingReplies.contains(t.awaiting) || isolated.containsKey(t.awaiting.node())) continue;
            timeout = t;
            break;
        }
        long toSegment = first == null ? Long.MAX_VALUE : Math.max(0, first.due - slotClock());
        long toTimeout = timeout == null ? Long.MAX_VALUE : Math.max(0, timeout.due - timeClock());
        if (first == null && timeout == null) return false;
        long jump = Math.min(toSegment, toTimeout);
        idleTicks += jump;
        idleEvents += jump;
        counts.merge("levels idle jumps " + (toSegment <= toTimeout ? "to a segment" : "to a timeout"), 1, Integer::sum);
        counts.merge("levels idle jump ticks", (int) jump, Integer::sum);
        List<Seq> due = new ArrayList<>();
        for (Seq q : seqsByDue) { if (q.due > slotClock()) break; due.add(q); }
        List<Action> actions = new ArrayList<>();
        for (Seq q : due) actions.addAll(fire(q, "at idle jump"));
        if (!actions.isEmpty())
        {
            List<Action> rest = new ArrayList<>(window);
            window.clear();
            window.addAll(actions);
            window.addAll(rest);
            return true;
        }
        return toTimeout <= toSegment;
    }

    /**
     * under seqClock=TAIL, with no event to open: the segments whose slot the clock has reached (by the tail's
     * decisions) fire now, in slot order, at the window's head (counted {@code at tail slot})
     * @return true if that enacted something
     */
    private boolean tailArrivals()
    {
        List<Seq> due = new ArrayList<>();
        for (Seq q : seqsByDue) { if (q.due > slotClock()) break; due.add(q); }
        List<Action> actions = new ArrayList<>();
        for (Seq q : due) actions.addAll(fire(q, "at tail slot"));
        if (actions.isEmpty()) return false;
        List<Action> rest = new ArrayList<>(window);
        window.clear();
        window.addAll(actions);
        window.addAll(rest);
        return true;
    }

    /**
     * (measurement) as an event opens, before its deliveries: for each earlier round 1, 2, 4 and 8 events back, how many of
     * the recipients outside its cut whose fate was DELIVER have received it: none (the round is still at its cut),
     * some, or all; counted {@code levels late <PA|other> after <k>: none|some|all}
     */
    private void lateStats(Round opening)
    {
        for (java.util.Iterator<LateTrack> it = lateTracks.iterator() ; it.hasNext() ; )
        {
            LateTrack t = it.next();
            long k = openedEvents - t.at;
            if (k > 8) { it.remove(); continue; }
            if (k != 1 && k != 2 && k != 4 && k != 8) continue;
            int got = 0;
            for (Id id : t.deliver) if (t.round.delivered.containsKey(id)) ++got;
            String kind = t.round.roundKind == Levels.RoundKind.PRE_ACCEPT ? "PA" : "other";
            if (!t.deliver.isEmpty()) counts.merge("levels late " + kind + " after " + k + ": " + (got == 0 ? "none" : got < t.deliver.size() ? "some" : "all"), 1, Integer::sum);
            if (t.narrow != null)
                counts.merge("levels late PA narrow after " + k + ": " + (narrow(t.round, t.narrow) ? "kept" : "lost"), 1, Integer::sum);
        }
    }

    /** @return true if the round's reach in the shard (its sender included) leaves a slow quorum that has not received it */
    private static boolean narrow(Round round, Shard shard)
    {
        int reach = 0;
        for (Id id : shard.nodes) if (Roles.witness(round, id)) ++reach;
        return reach <= shard.nodes.size() - Shard.slowQuorumSize(shard.nodes.size());
    }
    final ArrayDeque<Event> queue = new ArrayDeque<>();
    final ArrayDeque<Action> window = new ArrayDeque<>();
    /** the pending set: sent, undelivered requests of fate DELIVER, by the event that deferred them (their age) */
    final Held pendingSet;
    long eventCount;
    final Roles roles;
    /** the schedule's text as the run began (see {@link #materialised}) */
    final String initialText;
    /** the suspect feature (R-interleaving.md 4.5): the flows whose first BEGIN round has had it, and those rounds (reply level QUORUM) */
    final Set<SFlow> suspectBegun = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<Round> suspectRounds = Collections.newSetFromMap(new IdentityHashMap<>());

    public RoundEngine(Schedule schedule, ScheduleContext context, Rounds parts, RandomSource random)
    {
        super(schedule, context, parts, random);
        this.roles = new Roles(parts);
        this.pendingSet = new Held(parts);
        this.initialText = schedule.toText();
    }

    @Override
    public @Nullable Decision decide(DirectedSimulation simulation, Choices choices)
    {
        return redecide(simulation, choices);
    }

    @Override
    protected @Nullable Decision redecide(DirectedSimulation simulation, Choices choices)
    {
        Decision early = prelude(simulation, choices);
        if (early != null)
            return early;
        this.simulation = simulation;
        ++decisionIndex;

        Set<InFlight> inFlight = Collections.newSetFromMap(new IdentityHashMap<>(choices.messages.size()));
        for (InFlight message : choices.messages) inFlight.add(message);
        inFlightNow = choices.messages;
        inFlightSet = inFlight;
        pendingSet.retainAll(inFlight);
        if (windowFrom.size() > 256) windowFrom.keySet().retainAll(inFlight);
        if (gapTracked.size() > 256) gapTracked.keySet().retainAll(inFlight);
        // measurement: messages in flight and held pending at decisions (the per-decision scans' lengths)
        counts.merge("levels scan in flight at decisions", choices.messages.size(), Integer::sum);
        counts.merge("levels scan pending at decisions", pendingSet.size(), Integer::sum);
        counts.merge("levels scan decisions", 1, Integer::sum);

        // 1. register newly sent rounds as round events, in the order sent; a round repeated more than MAX_REPEATS
        //    times (e.g. a fetch or poll that retries without the clock advancing) is throttled to the liveness tail, as
        //    in the positions model, so that a retry loop cannot starve the pending set
        List<InFlight> throttled = new ArrayList<>();
        for (InFlight message : choices.messages)
        {
            if (message.isFromClient() || message.isReply()) continue;
            Round round = parts.round(message);
            if (round != null && round.occurrence > MAX_REPEATS && !events.containsKey(round)) { throttled.add(message); continue; }
            if (round != null && !events.containsKey(round) && !armedCrashes.isEmpty() && crashArmedBefore(round))
                continue;
            if (round != null && !events.containsKey(round))
                crashBefore(round);
            if (round != null && !events.containsKey(round))
            {
                if (round.ballot > 0) partAtNext(round);
                { SFlow f = flowOf(round.flow); if (f != null) lastRoundOf.put(f, round); }
                Event event = new Event(round, eventCount++);
                events.put(round, event);
                enqueue(event);
                if (schedule.slowLevelWeights != null)
                    slowPathAtNext(round);
                int sentOp = coordinatorPreAcceptOp(round);
                if (sentOp > 0)
                    gapAtSent(sentOp, round, choices.messages);
                if (sentOp > 0 && releasedY.containsKey(sentOp))
                {
                    Object[] rel = releasedY.get(sentOp);
                    int x = coordinators[sentOp] == null ? -1 : anchorOf(coordinators[sentOp]).op;
                    rel[3] = decisionIndex;
                    rel[4] = x < 0 ? "X none" : preAcceptState(x, null);
                    int ahead = 0;
                    for (Event e : queue) { if (e == event) break; ++ahead; }
                    rel[5] = ahead;
                }
            }
        }

        // 1. (continued) armed crashes whose reply level is met, or whose round has nothing left in flight
        if (!armedCrashes.isEmpty())
            fireArmedCrashes(choices);

        // 1a. node faults at their anchors, and heals after their number of round events (step 6)
        if (!schedule.faults.isEmpty() || crashes > 0)
            faultsAndHeals(simulation, false);

        // 1a'. coordinator timeouts due (R-gaps.md G6): a dropped request's awaited reply, its round's number of events on
        if (!timeoutsDue.isEmpty())
        {
            Decision timeout = timeoutDue(choices);
            if (timeout != null) return released(false, count(timeout));
        }

        // 1b. a suspect recovery starts once its transaction's PreAccept has reached SUSPECT_FAST electors in every shard
        //     (its anchor X/PA#0:del:SUSPECT_FAST, R-interleaving.md 4.5), even within a window
        //     Under anchors (4.4), every recovery starts once its anchor is reached (a suspect one at the level above, if
        //     its anchor is on X's PreAccept)
        {
            for (SFlow flow : flows)
            {
                if (flow.genes.type != Schedule.FlowType.REC || flow.start.done) continue;
                String hit = recoveryReady(flow);
                if (hit == null) continue;
                Decision start = starts.directStart(simulation, flow);
                if (start != null && relations != null && relations.anchors.get(flow.genes.label()) == anchorOf(flow)) counts.merge("relation anchor R " + (hit.contains("early") ? "fallback early" : "reached"), 1, Integer::sum);
                if (start != null && relations != null) relationStarts.put(flow.genes.label(), hit.contains("early") ? "fallback early" : hit.contains("suspect") ? "suspect level" : "reached");
                if (start != null && anchorOf(flow).recovered) counts.merge("levels anchor recovery other " + (hit.contains("early") ? "fallback early" : hit.contains("suspect") ? "suspect level" : "reached"), 1, Integer::sum);
                if (start != null && schedule.anchorOtherCoordChance > 0) { Anchor drawn = anchor(schedule, flow.genes); if (drawn.other && !drawn.recovered && anchorOf(flow).op != flow.genes.op) counts.merge("levels anchor recovery other coord " + (hit.contains("early") ? "fallback early" : "reached"), 1, Integer::sum); }
                if (start != null) { counts.merge(hit, 1, Integer::sum); if (lastReleased) counts.merge("levels anchor reached through a release", 1, Integer::sum); return start; }
            }
        }

        // 1c. a planned Waiting fetch starts at its anchor, through a progress log run of its transaction at its node
        {
            Decision fetch = fetchStart(choices);
            if (fetch != null) return released(false, fetch);
        }

        // 1d. under homeRuns=GENES, a scheduled Home progress log run whose slot has come (R-tail.md P2)
        if (schedule.homeRuns == Schedule.HomeRuns.GENES)
        {
            Decision home = homeRun(choices);
            if (home != null) return released(false, home);
        }

        // 2. the open window's next decided action
        while (!window.isEmpty())
        {
            Action action = window.poll();
            if (action.verb == Choice.Verb.SLOW)
            {
                Decision slow = slowMark(action, choices);
                if (slow != null) return released(false, count(slow));
                continue;
            }
            if (!inFlight.contains(action.message)) continue;
            Choice.Verb verb = action.message.permits(action.verb) ? action.verb : action.message.permits(DROP) && action.verb == FAIL ? DROP : DELIVER;
            return released(false, count(verb == DELIVER ? deliver(action.message, action.category, null) : Decision.of(action.message, verb, action.category)));
        }

        // 3. client submissions and messages of no round are delivered as they come; replies as they come (IMMEDIATE), or
        //    under LEVELLED until their round's reply level is met (the rest join the pending set), by keyed order
        InFlight reply = null;
        long replyKey = Long.MAX_VALUE;
        for (InFlight message : choices.messages)
        {
            if (message.isFromClient())
            {
                if (heldSubmission(message)) continue;
                return released(false, count(deliver(message, "levels unrounded", null)));
            }
            if (!message.isReply() && parts.round(message) == null)
                return released(false, count(deliver(message, "levels unrounded", null)));
            if (!message.isReply() || pendingSet.containsKey(message)) continue;
            if (schedule.replies == Schedule.Replies.LEVELLED && !shouldHear(message))
            {
                Decision lost = replyFate(message, choices);
                if (lost != null) return released(false, count(lost));
                pendingSet.put(message, eventCount);
                if (sequences()) holdReply(message);
                counts.merge("levels reply deferred", 1, Integer::sum);
                continue;
            }
            long key = mixKey(schedule.levelsSeed ^ message.src().id * 0x9E3779B97F4A7C15L ^ message.requestId());
            if (key < replyKey) { replyKey = key; reply = message; }
        }
        if (reply != null)
            return released(false, count(deliver(reply, "levels reply", null)));

        // 4. open the next round event
        while (!queue.isEmpty())
        {
            Event event = queue.poll();
            open(event, choices.messages);
            if (!window.isEmpty())
                return redecide(simulation, choices);
        }

        // 4'. under seqClock=TAIL, segments whose slot the tail's decisions have reached (R-tail.md P3)
        if (tailTicks > 0 && tailArrivals())
            return redecide(simulation, choices);

        // 4a. crashes at slots their flows never sent fire at the flows' last rounds, once nothing of them is in flight
        if (schedule.deadCrashAt == Schedule.DeadCrash.IMMEDIATE)
            fireDeadCrashes(choices);

        // (5. the skeleton's starts without anchors, a recovery once its transaction's PreAccept has been sent, were
        //  retired with anchors=false in R-simplify.md P8)

        // 6. the liveness rules: the oldest pending message an anchor needs (R-interleaving.md 14.4, rule D; anchors are
        //    waiters served first), then the oldest a waiter needs (a flow still running whose latest round is short of its
        //    quorum or reply level, 14.2), then the oldest
        reserved = reservations();
        if (!heldBy.isEmpty())
        {
            InFlight met = holdsAtDecision();
            if (met != null)
            {
                pendingSet.remove(met);
                counts.merge("hold released met", 1, Integer::sum);
                noteHeldRelease(met, "met");
                return released(true, count(deliver(met, "levels release hold met", null)));
            }
        }
        InFlight release = anchorPending(choices);
        if (release != null && early(release, "early anchor"))
            return redecide(simulation, choices);
        if (release != null)
        {
            pendingSet.remove(release);
            return released(true, count(deliver(release, "levels release anchor", null)));
        }
        release = oldestPending(true);
        if (release != null && early(release, "early waiter"))
            return redecide(simulation, choices);
        if (release != null)
        {
            pendingSet.remove(release);
            return released(true, count(deliver(release, "levels release waiter", null)));
        }
        // (under waiter=CALLBACK, R-tail.md P1: then the oldest held message whose reply a live coordination awaits)
        release = schedule.waiter == Schedule.Waiter.CALLBACK ? oldestAwaitedByCallback(choices) : null;
        if (release != null && early(release, "early callback"))
            return redecide(simulation, choices);
        if (release != null)
        {
            pendingSet.remove(release);
            return released(true, count(deliver(release, "levels release callback", null)));
        }
        // (under rule C, R 14.3, the user's decision: a message no waiter needs is released only when nothing else can
        //  happen, i.e. after heals, fallback starts and the positions tail's timeouts, progress log runs and clock; the
        //  drain at the end of the work is unchanged)
        if (sequences() && !endSeen && simulation.isWorkComplete()) endStats();
        release = !simulation.isWorkComplete() ? null : oldestPending(false);
        if (release != null && early(release, "drain"))
            return redecide(simulation, choices);
        if (release != null)
        {
            pendingSet.remove(release);
            return released(true, count(deliver(release, simulation.isWorkComplete() ? "levels drain" : "levels release unawaited", null)));
        }
        // (under idle=JUMP, before any fallback or tail action: the clocks jump to the earliest scheduled slot left, a
        //  segment holding messages or a registered timeout, which fires)
        if (schedule.idle == Schedule.Idle.JUMP && !simulation.isWorkComplete() && idleJump(choices))
            return redecide(simulation, choices);
        // (a flow whose anchor is never reached starts at quiescence, counted: heals first, then held coordinators in their
        //  order, then recoveries)
        if (schedule.relVersion >= 3 && !heldBy.isEmpty() && !simulation.isWorkComplete())
        {
            // (R59: before any quiescence start, a relation hold (one released by an anchor) still live is released, oldest
            //  first: its flow may need the held message to progress, and a recovery started now would preempt it)
            //  (R60, relQuiesceHolds: OWN_FIRST, first the holds of the flow the release anchor waits on, its own messages;
            //  OWN_ONLY, only those, the others kept through the quiescence start: releasing X's PreAccept to L's voters
            //  before L has decided lets L witness X)
            Schedule.QuiesceHolds mode = schedule.relQuiesceHolds;
            for (int pass = mode == Schedule.QuiesceHolds.OLDEST ? 1 : 0 ; pass < (mode == Schedule.QuiesceHolds.OWN_ONLY ? 1 : 2) ; ++pass)
            {
                for (Map.Entry<InFlight, Relations.Hold> e : heldBy.entrySet())
                {
                    InFlight m = e.getKey();
                    Relations.Hold h = e.getValue();
                    if (h.releaseAnchor == null || !pendingSet.containsKey(m) || !inFlightSet.contains(m)) continue;
                    boolean own = h.holder.equals("T" + h.releaseAnchor.op + ".COORD");
                    if (pass == 0 && !own) continue;
                    heldBy.remove(m);
                    pendingSet.remove(m);
                    counts.merge("hold released before quiescence starts", 1, Integer::sum);
                    counts.merge("hold released before quiescence starts " + (own ? "own" : "other"), 1, Integer::sum);
                    noteHeldRelease(m, "before quiescence starts");
                    return released(true, count(deliver(m, "levels release hold quiescence", null)));
                }
            }
        }
        if (faultsAndHeals(simulation, true))
            return redecide(simulation, choices);
        {
            for (InFlight message : choices.messages)
            {
                if (!message.isFromClient() || !heldSubmission(message)) continue;
                submitted.add((int) message.packet.requestId);
                recordRelease((int) message.packet.requestId);
                counts.merge("levels anchor coordinator fallback quiescence", 1, Integer::sum);
                if (reservedForY.contains((int) message.packet.requestId)) counts.merge("levels suspect dissent reserved Y fell back", 1, Integer::sum);
                counts.merge("levels anchor fallback quiescence why " + whyUnreached(anchorOf(coordinators[(int) message.packet.requestId]), "COORD"), 1, Integer::sum);
                return released(false, count(deliver(message, "levels unrounded", null)));
            }
        }
        {
            for (SFlow flow : flows)
            {
                if (flow.genes.type != Schedule.FlowType.REC || flow.start.done || !preAcceptSent(flow.genes.op)) continue;
                Decision start = starts.directStart(simulation, flow);
                if (start != null)
                {
                    counts.merge("levels anchor recovery fallback quiescence", 1, Integer::sum);
                    if (relations != null && relations.anchors.get(flow.genes.label()) == anchorOf(flow)) counts.merge("relation anchor R fallback quiescence", 1, Integer::sum);
                    if (relations != null) relationStarts.put(flow.genes.label(), "fallback quiescence");
                    if (anchorOf(flow).recovered) counts.merge("levels anchor recovery other fallback quiescence", 1, Integer::sum);
                    counts.merge("levels anchor fallback quiescence why " + whyUnreached(anchorOf(flow), isSuspect(flow) ? "REC suspect" : "REC"), 1, Integer::sum);
                    return start;
                }
            }
        }
        lastReleased = false;
        Decision tail = this.tail.tail(simulation, choices, Collections.emptyList(), throttled);
        if (tail != null && schedule.seqClock == Schedule.SeqClock.TAIL && sequences()) ++tailTicks;
        if (tail != null && schedule.homeRuns == Schedule.HomeRuns.GENES) ++homeTailTicks;
        if (tail != null)
        {
            // (measurement: liveness-tail episodes, runs of consecutive tail decisions)
            long call = simulation.calls();
            if (lastTailDecision != call - 1) counts.merge("tail episodes", 1, Integer::sum);
            if (lastTailDecision != call) counts.merge("tail decisions", 1, Integer::sum);
            // (measurement: tail decisions taken while a segment still holds messages, by the decision's category)
            if (sequences() && lastTailDecision != call && earliestHolding() != null)
            {
                counts.merge("tail with segments held", 1, Integer::sum);
                counts.merge("tail with segments held: " + tail.category, 1, Integer::sum);
            }
            lastTailDecision = call;
        }
        if (tail == null && schedule.deadCrashAt == Schedule.DeadCrash.QUIESCENT && fireDeadCrashes(choices))
            return redecide(simulation, choices);
        if (tail == null)
        {
            release = oldestPending(false);
            if (release == null && !heldBy.isEmpty())
            {
                // (nothing else can happen: the oldest live held message is released)
                for (InFlight m : heldBy.keySet()) if (pendingSet.containsKey(m) && inFlightSet.contains(m)) { release = m; break; }
                if (release != null) { heldBy.remove(release); counts.merge("hold released quiescence", 1, Integer::sum); noteHeldRelease(release, "quiescence"); }
            }
            if (release != null && early(release, simulation.isWorkComplete() ? "drain" : "at quiescence"))
                return redecide(simulation, choices);
            if (release != null)
            {
                pendingSet.remove(release);
                return released(true, count(deliver(release, simulation.isWorkComplete() ? "levels drain" : "levels release unawaited", null)));
            }
        }
        return tail;
    }

    /** @return true if the reply is needed to meet its round's reply level in some shard of its sender (or is local) */
    private boolean shouldHear(InFlight reply)
    {
        Round round = parts.round(reply);
        if (round == null || reply.src().equals(reply.dst()) || round.occurrence > MAX_REPEATS)
            return true;
        Levels.RoundKind kind = round.roundKind;
        Schedule.RoundGenes genes = genesOf(keyOf(round), kind);
        Levels.Level replyLevel = suspectRounds.contains(round) ? Levels.Level.QUORUM : genes.reply;
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        if (shards == null || shards.isEmpty())
            return replyLevel != Levels.Level.NONE;
        accord.primitives.TxnId txnId = context.txnId(op);
        boolean inShard = false;
        for (int si = 0 ; si < shards.size() ; ++si)
        {
            Shard shard = shards.get(si);
            if (!shard.contains(reply.src())) continue;
            inShard = true;
            Schedule.ShardGenes sg = suspectRounds.contains(round) ? null : shardGenes(keyOf(round), genes, kind, si);
            int target = replyTarget(sg == null ? replyLevel : sg.reply, kind, shard, txnId);
            int heard = round.flow.node != null && shard.contains(round.flow.node) && !round.replyDelivered.containsKey(round.flow.node) ? 1 : 0; // (its own reply, local)
            if (heard == 1 && target == 1) target = 2; // (a reply level its own reply meets hears one other: R 14.5.1)
            for (Id id : round.replyDelivered.keySet()) if (shard.contains(id)) ++heard;
            if (heard < target) return true;
        }
        return !inShard && replyLevel != Levels.Level.NONE;
    }

    private int replyTarget(Levels.Level level, Levels.RoundKind kind, Shard shard, @Nullable accord.primitives.TxnId txnId)
    {
        Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
        int target = Levels.reply(level, kind, params);
        while (target == Levels.VOID && Levels.REPLY.index(level) > 0)
        {
            level = Levels.REPLY.at(Levels.REPLY.index(level) - 1);
            target = Levels.reply(level, kind, params);
        }
        return target;
    }

    private boolean preAcceptSent(int op)
    {
        // (RoundKind PRE_ACCEPT is exactly the kind PRE_ACCEPT)
        return !indexedRounds("T" + op, Levels.RoundKind.PRE_ACCEPT).isEmpty();
    }

    /**
     * @return the oldest pending message (of those a waiter needs, if {@code awaited}: under the short-waiter rule, of a
     *         flow still running whose latest round is short ({@link #isShort}); else of its flow's latest round), ties keyed
     */
    private @Nullable InFlight oldestPending(boolean awaited)
    {
        return oldestPending(awaited, null);
    }

    /** the pending messages reserved for an arranged dissent at the current decision (rule E; see {@link #reservations}) */
    private @Nullable Set<InFlight> reserved;
    /** every message ever reserved, and the transactions Y they were reserved for */
    private final Set<InFlight> everReserved = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<Integer> reservedForY = new HashSet<>();

    /**
     * @return the reservations for the arranged dissent (R-interleaving.md 14.4 rule E): while a coordinator Y is held on
     *         its anchor on an earlier conflicting X with a FALSE_SUSPECT recovery planned, X's pending PreAccepts to
     *         electors that have not voted for X are released by no liveness rule (anchor, waiter, unawaited), so that
     *         Y's PreAccept can reach them first (its cut's head, {@link #anchorHeads}); once Y starts, they are free;
     *         counted when Y falls back (could not start at its anchor) with reservations
     */
    private @Nullable Set<InFlight> reservations()
    {
        if (pendingSet.isEmpty())
            return null;
        Set<InFlight> result = null;
        for (int y = 1 ; y < coordinators.length ; ++y)
        {
            if (coordinators[y] == null || submitted.contains(y)) continue;
            int x = anchorOf(coordinators[y]).op;
            accord.primitives.TxnId tx = context.txnId(x), ty = context.txnId(y);
            List<Shard> shards = context.shards(x);
            if (tx == null || shards == null || shards.isEmpty() || !falseSuspectPlanned(x, shards, tx)) continue;
            // (Y's TxnId is not issued while held: its kind witnesses X's if either kind is a write or sync point, as anchorHeads checks once issued)
            if (ty != null && !(ty.kind().witnesses(tx) || tx.kind().witnesses(ty))) continue;
            String xl = "T" + x;
            for (Map.Entry<Round, LinkedHashMap<InFlight, Long>> held : pendingSet.byRound().entrySet())
            for (InFlight m : held.getValue().keySet())
            {
                if (m.isReply()) continue;
                Round p = held.getKey();
                if (p.ballot != 0 || !xl.equals(Roles.labelOf(p)) || p.roundKind != Levels.RoundKind.PRE_ACCEPT || roles.voted(xl, m.dst())) continue;
                boolean elector = false;
                for (Shard shard : shards) elector |= shard.contains(m.dst()) && shard.isInFastPath(m.dst());
                if (!elector) continue;
                if (result == null) result = Collections.newSetFromMap(new IdentityHashMap<>());
                result.add(m);
                if (everReserved.add(m)) counts.merge("levels suspect dissent reserved", 1, Integer::sum);
                reservedForY.add(y);
            }
        }
        return result;
    }

    private @Nullable InFlight oldestPending(boolean awaited, @Nullable java.util.function.Predicate<InFlight> only)
    {
        return oldestPending(awaited, only, null);
    }

    /**
     * {@link #oldestPending(boolean, java.util.function.Predicate)}, of the rounds of transaction {@code label} only if
     * given (the predicate must reject the others); searched over the held messages' rounds (R-tail.md section 4)
     * unless neither is given, with ties as a scan in the order held (the first held wins)
     */
    private @Nullable InFlight oldestPending(boolean awaited, @Nullable java.util.function.Predicate<InFlight> only, @Nullable String label)
    {
        if (!awaited && label == null)
            return oldestPendingScan(only);
        InFlight best = null;
        long bestAge = Long.MAX_VALUE, bestKey = Long.MAX_VALUE, bestNumber = Long.MAX_VALUE;
        for (Map.Entry<Round, LinkedHashMap<InFlight, Long>> held : pendingSet.byRound().entrySet())
        {
            Round round = held.getKey();
            if (label != null && !label.equals(Roles.labelOf(round))) continue;
            if (awaited && parts.latestOf(round.flow) != round) continue;
            boolean checked = !awaited;
            for (Map.Entry<InFlight, Long> e : held.getValue().entrySet())
            {
                if (only != null && !only.test(e.getKey())) continue;
                if (reserved != null && reserved.contains(e.getKey())) continue;
                if (awaited && totalHeld(e.getKey())) continue;
                if (!checked)
                {
                    // (as the scan: the round's shortness is asked once one of its messages passes the filters)
                    if (!isShort(round)) break;
                    checked = true;
                }
                long age = e.getValue();
                if (age > bestAge) continue;
                long key = mixKey(schedule.levelsSeed ^ e.getKey().dst().id * 0x9E3779B97F4A7C15L ^ e.getKey().requestId());
                long number = pendingSet.number(e.getKey());
                if (age < bestAge || key < bestKey || (key == bestKey && number < bestNumber))
                {
                    best = e.getKey();
                    bestAge = age;
                    bestKey = key;
                    bestNumber = number;
                }
            }
        }
        return best;
    }

    /** {@link #oldestPending(boolean, java.util.function.Predicate)} over every held message, in the order held */
    private @Nullable InFlight oldestPendingScan(@Nullable java.util.function.Predicate<InFlight> only)
    {
        InFlight best = null;
        long bestAge = Long.MAX_VALUE, bestKey = Long.MAX_VALUE;
        for (Map.Entry<InFlight, Long> e : pendingSet.entrySet())
        {
            if (only != null && !only.test(e.getKey())) continue;
            if (reserved != null && reserved.contains(e.getKey())) continue;
            long key = mixKey(schedule.levelsSeed ^ e.getKey().dst().id * 0x9E3779B97F4A7C15L ^ e.getKey().requestId());
            if (e.getValue() < bestAge || (e.getValue() == bestAge && key < bestKey))
            {
                best = e.getKey();
                bestAge = e.getValue();
                bestKey = key;
            }
        }
        return best;
    }

    /**
     * @return the oldest held message (ties keyed, then the first held, as {@link #oldestPending}; none reserved by
     *         rule E) whose reply a live coordination awaits: a registered callback ({@link Choices#awaitingReplies})
     *         whose round's flow, if scheduled, has not crashed (R-tail.md P1; {@link Schedule.Waiter#CALLBACK})
     */
    private @Nullable InFlight oldestAwaitedByCallback(Choices choices)
    {
        if (pendingSet.isEmpty())
            return null;
        InFlight best = null;
        long bestAge = Long.MAX_VALUE, bestKey = Long.MAX_VALUE, bestNumber = Long.MAX_VALUE;
        for (accord.test.impl.directed.DirectedNetwork.AwaitingReply a : choices.awaitingReplies)
        {
            List<InFlight> held = pendingSet.byWaitKey(requestKey(a.node(), a.messageId()));
            if (held == null) continue;
            Round r = a.isClientPoll() ? null : parts.round(a);
            SFlow f = r == null ? null : flowOf(r.flow);
            if (f != null && f.crashed) continue;
            for (InFlight m : held)
            {
                if (reserved != null && reserved.contains(m)) continue;
                if (totalHeld(m)) continue;
                long age = pendingSet.get(m);
                if (age > bestAge) continue;
                long key = mixKey(schedule.levelsSeed ^ m.dst().id * 0x9E3779B97F4A7C15L ^ m.requestId());
                long number = pendingSet.number(m);
                if (age < bestAge || key < bestKey || (key == bestKey && number < bestNumber))
                {
                    best = m;
                    bestAge = age;
                    bestKey = key;
                    bestNumber = number;
                }
            }
        }
        if (best != null) counts.merge("levels release callback by " + abbreviation(parts.round(best) == null ? "?" : parts.round(best).kind) + (best.isReply() ? " reply" : " request"), 1, Integer::sum);
        return best;
    }

    /**
     * @return true if the round's flow is still running (it has not crashed) and the round is short of what its sender
     *         needs in some shard: the replies heard (its own local one included) are fewer than its tracker's quorum
     *         (r for a BEGIN, q for other protocol rounds, one for aux rounds) or its reply level, each capped at the
     *         shard's recipients of the round (R-interleaving.md 14.2, the waiter)
     */
    private boolean isShort(Round round)
    {
        SFlow flow = byPartsFlow.get(round.flow);
        if (flow != null && flow.crashed)
            return false;
        Levels.RoundKind kind = round.roundKind;
        Schedule.RoundGenes genes = genesOf(keyOf(round), kind);
        Levels.Level replyLevel = suspectRounds.contains(round) ? Levels.Level.QUORUM : genes.reply;
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        Id self = round.flow.node;
        if (shards == null || shards.isEmpty())
        {
            int heard = round.replyDelivered.size() + (self != null && round.sent.containsKey(self) && !round.replyDelivered.containsKey(self) ? 1 : 0);
            return heard < Math.min(1, round.sent.size());
        }
        accord.primitives.TxnId txnId = context.txnId(op);
        for (int si = 0 ; si < shards.size() ; ++si)
        {
            Shard shard = shards.get(si);
            int recipients = 0, heard = 0;
            for (Id id : shard.nodes)
            {
                boolean local = id.equals(self);
                if (!round.sent.containsKey(id) && !local) continue;
                ++recipients;
                if (round.replyDelivered.containsKey(id) || local) ++heard;
            }
            if (recipients == 0) continue;
            Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
            Schedule.ShardGenes sg = suspectRounds.contains(round) ? null : shardGenes(keyOf(round), genes, kind, si);
            int reply = replyTarget(sg == null ? replyLevel : sg.reply, kind, shard, txnId);
            if (reply == 1 && self != null && shard.contains(self)) reply = 2;
            int need = Math.max(kind == Levels.RoundKind.AUX ? 1 : params.quorum(kind), reply);
            if (heard < Math.min(need, recipients)) return true;
        }
        return false;
    }

    /**
     * @return the oldest pending message an anchor needs (R-interleaving.md 14.4, rule D): of a held coordinator, its
     *         anchor round's on the anchor's side (requests, or replies; to electors at an electors' level; in its shard,
     *         if named), or once reached, X's requests to its node (so that it sees X); of a recovery not yet started, the
     *         same for its anchor (a suspect one's at the suspect level: X's PreAccepts to electors)
     */
    private @Nullable InFlight anchorPending(Choices choices)
    {
        if (pendingSet.isEmpty())
            return null;
        for (InFlight message : choices.messages)
        {
            if (!message.isFromClient()) continue;
            int op = (int) message.packet.requestId;
            if (op <= 0 || op >= coordinators.length || coordinators[op] == null || submitted.contains(op)) continue;
            Anchor anchor = anchorOf(coordinators[op]);
            InFlight release;
            if (reached(anchor, "") == null) release = anchorPending(anchor, null);
            else release = anchorPending(new Anchor(anchor.op, null, 'd', Levels.Level.NONE, false), context.coordinator(op));
            if (release != null) return release;
        }
        for (SFlow flow : flows)
        {
            if (flow.genes.type != Schedule.FlowType.REC || flow.start.done) continue;
            Anchor anchor = anchorOf(flow);
            if (isSuspect(flow) && anchor.kind == Levels.RoundKind.PRE_ACCEPT)
                anchor = new Anchor(flow.genes.op, Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.SUSPECT_FAST, true);
            InFlight release = anchorPending(anchor, null);
            if (release != null) return release;
        }
        return null;
    }

    /** @return the oldest pending message of the anchor's rounds on its side (any of X's requests to {@code to}, if given) */
    private @Nullable InFlight anchorPending(Anchor anchor, @Nullable Id to)
    {
        if (anchor.side == 's' || (to == null && (anchor.kind == null || anchor.level == Levels.Level.NONE)))
            return null;
        String label = "T" + anchor.op;
        List<Shard> shards = context.shards(anchor.op);
        Shard only = anchor.shard >= 0 && shards != null && !shards.isEmpty() ? shards.get(Math.min(anchor.shard, shards.size() - 1)) : null;
        boolean electors = to == null && Levels.electorsOnly(anchor.level);
        boolean replies = to == null && anchor.side == 'r';
        Levels.RoundKind kind = anchor.kind;
        if (to == null && roundsOf(label, kind, anchor.recovered).isEmpty())
        {
            // (the kind order's fallback, as reached does: the latest later kind sent)
            kind = null;
            for (int i = anchor.kind.ordinal() + 1 ; i < KIND_ORDER.length ; ++i)
                if (!roundsOf(label, KIND_ORDER[i], anchor.recovered).isEmpty()) kind = KIND_ORDER[i];
            if (kind == null) return null;
        }
        Levels.RoundKind k = kind;
        return oldestPending(false, m -> {
            if (totalHeld(m)) return false;
            Round round = parts.round(m);
            if (round == null || !label.equals(Roles.labelOf(round)) || m.isReply() != replies) return false;
            if (to != null) return m.dst().equals(to);
            if (round.roundKind != k || (anchor.recovered && round.ballot <= 0)) return false;
            Id node = replies ? m.src() : m.dst();
            if (only != null && !only.contains(node)) return false;
            if (shards == null) return true;
            for (Shard shard : shards)
                if (shard.contains(node) && (!electors || shard.isInFastPath(node))) return true;
            return false;
        }, label);
    }

    /** resolve the event's cut, fates and order (section 5, steps 1 and 4; no composition or catch-up yet) */
    /** queue a new round event at a keyed uniform position among the queued events, keyed by the round */
    private void enqueue(Event event)
    {
        if (queue.isEmpty()) { queue.add(event); return; }
        int n = queue.size();
        int at = Math.min(n, (int) (unit(mixKey(schedule.levelsSeed ^ mixKey(keyOf(event.round).hashCode()) ^ 0xE7E7L)) * (n + 1)));
        counts.merge("levels event placed " + (at == n ? "last" : "ahead of " + (n - at <= 2 ? "1-2" : "3+")), 1, Integer::sum);
        if (at == n) { queue.add(event); return; }
        List<Event> list = new ArrayList<>(queue);
        list.add(at, event);
        queue.clear();
        queue.addAll(list);
    }

    private void open(Event event, List<InFlight> messages)
    {
        Round round = event.round;
        List<InFlight> requests = new ArrayList<>();
        for (InFlight message : messages)
            if (!message.isFromClient() && !message.isReply() && parts.round(message) == round)
                requests.add(message);
        if (requests.isEmpty())
            return;
        ++openedEvents;
        counts.merge("levels late horizon events", 1, Integer::sum);
        if (openedEvents == 1) counts.merge("levels late horizon flows", flows.size(), Integer::sum);
        if (horizon < 0) horizon = Math.round(schedule.lateHorizonPerFlow * flows.size());
        lateStats(round);
        String key = keyOf(round);
        Schedule.RoundGenes genes = genesOf(key, round.roundKind);
        int yOp = coordinatorPreAcceptOp(round);
        if (yOp >= 0 && schedule.pairTimestampChance > 0)
            pairTimestamps(yOp, requests);
        List<Action> before = new ArrayList<>(), with = new ArrayList<>();
        Set<String> skip = new HashSet<>();
        Set<Id> cut = suspectCut(event, round, requests, genes, before, skip);
        if (cut != null) cutOfRound.put(round, cut);
        if (cut == null)
        {
            counts.merge("levels cut " + genes.cut, 1, Integer::sum);
            java.util.function.Predicate<Id> head = anchorHeads(round, skip);
            if (Relations.on(schedule))
            {
                String rl = Roles.labelOf(round);
                SFlow sf = flowOf(round.flow);
                List<Id> recipients = new ArrayList<>();
                for (InFlight m : requests) recipients.add(m.dst());
                relationHeadsNow = rl == null || opOf(rl) < 0 ? null : relations().headsFor(round, sf == null ? null : sf.genes.label(), opOf(rl), recipients);
                if (rl != null && opOf(rl) >= 0 && round.roundKind == Levels.RoundKind.ACCEPT && round.flow.kind == Flow.Kind.COORD && round.ballot == 0 && relationTracedE.add(opOf(rl)))
                    relationTraceEarly(opOf(rl));
                if (rl != null && opOf(rl) >= 0 && round.roundKind == Levels.RoundKind.COMMIT && round.flow.kind == Flow.Kind.COORD && round.ballot == 0 && relationTraced.add(opOf(rl)))
                    relationTrace(opOf(rl));
            }
            String yRole = null;
            if (head == null)
            {
                Object[] y = recoveryYHead(round, key, requests);
                if (y != null) { yRole = (String) y[0]; head = (java.util.function.Predicate<Id>) y[1]; }
            }
            cut = cutOf(round, requests, genes, head);
            relationHeadsNow = null;
            if (yRole != null)
            {
                boolean inCut = false;
                for (Id id : cut) inCut |= head.test(id);
                counts.merge("levels recovery Y head " + yRole + (inCut ? " enacted" : " not in cut"), 1, Integer::sum);
            }
            cutOfRound.put(round, cut);
            cutLevelOf.put(round, String.valueOf(genes.cut));
            round.notes.add("cut " + genes.cut + " head " + (genes.cut == Levels.Level.ALL ? "-" : lastCutHead) + (head != null ? " anchored" : "") + " reply " + genes.reply);
        }
        else { cutLevelOf.put(round, "suspect"); round.notes.add("cut suspect reply " + genes.reply); }
        if (yOp > 0)
            gapAtEvent(yOp, cut);
        if (yOp > 0)
            overlapStats(yOp, cut);
        List<InFlight> inCut = new ArrayList<>(), awaited = new ArrayList<>();
        Set<Id> lateDeliver = new HashSet<>();
        Set<Schedule.Fate> lateFates = java.util.EnumSet.noneOf(Schedule.Fate.class);
        Seq seq = null;
        if (sequences() && genes.fate != null)
        {
            seq = new Seq(round, key, genes, genes.seq != null ? genes.seq : schedule.drawnSequence(key, round.roundKind), false);
            counts.merge("levels seq drawn " + (seq.segments.size() - 1), 1, Integer::sum);
            StringBuilder sn = new StringBuilder("seq");
            for (Schedule.Segment s : seq.segments) sn.append(' ').append(s.toText());
            round.notes.add(sn.toString());
        }
        for (InFlight message : requests)
        {
            if ((schedule.holdChance > 0 || Relations.on(schedule)) && holdAtEvent(round, message, cut))
            {
                pendingSet.put(message, event.index);
                awaited.add(message);
                continue;
            }
            if (cut.contains(message.dst())) { inCut.add(message); continue; }
            Schedule.Fate fate = fateOf(round, genes, message.dst());
            if (!message.dst().equals(round.flow.node)) { lateFates.add(fate); round.notes.add("late " + message.dst() + ' ' + fate); }
            if (sequences() && seq != null)
            {
                pendingSet.put(message, event.index);
                counts.merge("levels deferred", 1, Integer::sum);
                seq.held.put(message, fate);
                seqOf.put(message, seq);
                if (fate != Schedule.Fate.FAIL) awaited.add(message);
                if (fate == Schedule.Fate.DELIVER && !message.dst().equals(round.flow.node)) lateDeliver.add(message.dst());
                continue;
            }
            switch (fate)
            {
                case DELIVER: pendingSet.put(message, event.index); counts.merge("levels deferred", 1, Integer::sum); awaited.add(message); if (!message.dst().equals(round.flow.node)) lateDeliver.add(message.dst()); break;
                case DROP: window.add(new Action(message, DROP, "levels fate drop")); awaited.add(message); registerTimeout(round, key, genes, message); break;
                case FAIL: window.add(new Action(message, FAIL, "levels fate fail")); break;
            }
        }
        if (seq != null && !seq.held.isEmpty())
        {
            seq.prevAt = slotClock();
            schedule(seq);
            addSeq(seq);
        }
        if (lateFates.size() > 0) counts.merge("levels late fates " + (lateFates.size() > 1 ? "mixed" : "uniform"), 1, Integer::sum);
        if (!lateFates.isEmpty())
        {
            LateTrack t = new LateTrack(round, lateDeliver, openedEvents);
            if (round.flow.kind == Flow.Kind.COORD && round.ballot == 0 && round.roundKind == Levels.RoundKind.PRE_ACCEPT)
            {
                String label = Roles.labelOf(round);
                int op = label == null ? -1 : opOf(label);
                if (op >= 0)
                {
                    for (Shard shard : context.shards(op))
                    {
                        int reach = 0;
                        for (Id id : shard.nodes) if (cut.contains(id) || id.equals(round.flow.node)) ++reach;
                        if (reach <= shard.nodes.size() - Shard.slowQuorumSize(shard.nodes.size())) { t.narrow = shard; break; }
                    }
                }
            }
            lateTracks.add(t);
        }
        if (schedule.slowLevelWeights != null || genes.slow != null)
            slowMarks(round, key, genes, cut, requests, awaited);
        counts.merge("levels mode " + genes.mode, 1, Integer::sum);
        if (sequences() && schedule.seqOlderFirst > 0)
            olderFirst(round, cut, before);
        if (genes.mode == Schedule.Mode.COMPOSE || genes.mode == Schedule.Mode.BOTH || genes.mode == Schedule.Mode.DRAIN)
            compose(event, genes, cut, before, skip);
        if (genes.mode == Schedule.Mode.CATCH_UP || genes.mode == Schedule.Mode.BOTH || genes.mode == Schedule.Mode.DRAIN)
            catchUp(event, genes, cut, before, with);
        if (sequences())
            arrivals(before, with);
        for (InFlight message : inCut) with.add(new Action(message, DELIVER, "levels cut"));
        // the before-group, then the cut interleaved with the deliveries placed with it, by the order seed
        with.sort((a, b) -> Long.compare(orderKey(genes.ordSeed, a.message), orderKey(genes.ordSeed, b.message)));
        List<Action> ordered = new ArrayList<>(before);
        ordered.addAll(with);
        // (the cut's deliveries first, then the fates of the rest, so that a dropped request is not decided before the cut)
        List<Action> rest = new ArrayList<>(window);
        window.clear();
        window.addAll(ordered);
        window.addAll(rest);
        // (measurement: the event each windowed action came from)
        for (Action a : window) windowFrom.putIfAbsent(a.message, round);
        Tracer.opened(counts, event, window); // (the explainer's hook: no-op unless a Tracer is attached)
    }

    /**
     * The slow marks of a round's event (R-gaps.md G3): per shard of the round's transaction, the level's count of
     * awaited recipients outside the cut (fates DELIVER and DROP; electors only at PreAccept's ONE and FAST_EXCLUDED),
     * ranked by the round's keyed order, whose coordinator is told they are slow (their soft timer fires) with the
     * fates, before any reply of the event is heard: FAST_EXCLUDED marks e + 1 electors, so that prompt replies cannot
     * form a fast quorum. A void level steps down (FAST_EXCLUDED when at most e electors are outside the cut; ONE and
     * ALL when none is awaited); short marks those there are. Counted {@code levels slow <kind> <level>}: drawn, then
     * planned, short or void, and enacted once every mark of the round has been
     */
    private void slowMarks(Round round, String key, Schedule.RoundGenes genes, Set<Id> cut, List<InFlight> requests, List<InFlight> awaited)
    {
        Levels.RoundKind kind = round.roundKind;
        Levels.Level level = genes.slow != null ? genes.slow : schedule.drawnSlow(key, kind);
        if (level == Levels.Level.NONE) return;
        boolean pa = kind == Levels.RoundKind.PRE_ACCEPT;
        if (!pa && level == Levels.Level.FAST_EXCLUDED) level = Levels.Level.ALL; // (an explicit gene on another kind: as the draw renormalises)
        String what = "levels slow " + abbreviation(round.kind) + " " + level;
        counts.merge(what + " drawn", 1, Integer::sum);
        Id self = round.flow.node;
        List<InFlight> candidates = new ArrayList<>();
        for (InFlight m : awaited) if (!m.dst().equals(self) && m.awaiting() != null) candidates.add(m);
        candidates.sort((a, b) -> Long.compare(orderKey(genes.ordSeed, a), orderKey(genes.ordSeed, b)));
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? java.util.Collections.emptyList() : context.shards(op);
        accord.primitives.TxnId txnId = op < 0 ? null : context.txnId(op);
        Set<InFlight> marked = new java.util.LinkedHashSet<>();
        boolean isShort = false, isVoid = false;
        if (shards.isEmpty())
        {
            // (a round of no known transaction: its recipients as one group, FAST_EXCLUDED as ALL)
            if (candidates.isEmpty()) isVoid = true;
            else if (level == Levels.Level.ONE) marked.add(candidates.get(0));
            else marked.addAll(candidates);
        }
        for (Shard shard : shards)
        {
            Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
            int electorsOutside = 0;
            for (InFlight m : requests)
                if (shard.nodes.contains(m.dst()) && !cut.contains(m.dst()) && !m.dst().equals(self) && !shard.notInFastPath.contains(m.dst())) ++electorsOutside;
            Levels.Level l = level;
            if (l == Levels.Level.FAST_EXCLUDED && electorsOutside <= params.e) { l = Levels.Level.ONE; isVoid = true; }
            boolean electorsOnly = pa && l != Levels.Level.ALL;
            List<InFlight> inShard = new ArrayList<>();
            for (InFlight m : candidates)
                if (shard.nodes.contains(m.dst()) && (!electorsOnly || !shard.notInFastPath.contains(m.dst()))) inShard.add(m);
            if (inShard.isEmpty()) { isVoid = true; continue; }
            int target = l == Levels.Level.ONE ? 1 : l == Levels.Level.FAST_EXCLUDED ? params.e + 1 : inShard.size();
            if (inShard.size() < target) isShort = true;
            marked.addAll(inShard.subList(0, Math.min(target, inShard.size())));
        }
        counts.merge(what + (isVoid ? " void" : isShort ? " short" : " planned"), 1, Integer::sum);
        if (marked.isEmpty()) return;
        int[] tally = { marked.size(), 0 };
        for (InFlight m : marked)
        {
            Action a = new Action(m, Choice.Verb.SLOW, "levels slow mark");
            a.awaiting = m.awaiting();
            a.tally = tally;
            a.tag = what;
            window.add(a);
        }
    }

    /** @return the decision marking a slow mark's awaited reply slow, or null (counted no-op) if it is gone or already slow */
    private @Nullable Decision slowMark(Action action, Choices choices)
    {
        accord.test.impl.directed.DirectedNetwork.AwaitingReply awaiting = action.awaiting;
        boolean live = awaiting != null && !awaiting.isSlow() && choices.awaitingReplies.contains(awaiting) && java.util.Arrays.asList(awaiting.verbs()).contains(Choice.Verb.SLOW);
        --action.tally[0];
        if (!live) { ++action.tally[1]; counts.merge("levels slow no-op", 1, Integer::sum); }
        if (action.tally[0] == 0) counts.merge(action.tag + (action.tally[1] == 0 ? " enacted" : " partly enacted"), 1, Integer::sum);
        return live ? Decision.of(awaiting, Choice.Verb.SLOW, action.category) : null;
    }

    /** a registered coordinator timeout (R-gaps.md G6): the awaited reply, the event count it is due at, its keyed order and round */
    static final class DueTimeout
    {
        final accord.test.impl.directed.DirectedNetwork.AwaitingReply awaiting;
        final long due, order;
        final Round round;
        DueTimeout(accord.test.impl.directed.DirectedNetwork.AwaitingReply awaiting, long due, long order, Round round) { this.awaiting = awaiting; this.due = due; this.order = order; this.round = round; }
    }

    /** the coordinator timeouts registered, oldest due first (ties by the round's keyed order) */
    final List<DueTimeout> timeoutsDue = new ArrayList<>();

    /** register a dropped request's awaited reply to time out after its round's drawn number of events (if EVENTS) */
    private void registerTimeout(Round round, String key, Schedule.RoundGenes genes, InFlight message)
    {
        if (schedule.timeoutDelayWeights == null && genes.timeoutEvents == null) return;
        int n = genes.timeoutEvents != null ? genes.timeoutEvents : schedule.drawnTimeout(key);
        if (n <= 0 || message.awaiting() == null) return;
        DueTimeout t = new DueTimeout(message.awaiting(), timeClock() + n, orderKey(genes.ordSeed, message), round);
        int at = timeoutsDue.size();
        while (at > 0 && (timeoutsDue.get(at - 1).due > t.due || (timeoutsDue.get(at - 1).due == t.due && timeoutsDue.get(at - 1).order > t.order))) --at;
        timeoutsDue.add(at, t);
        counts.merge("levels timeout registered", 1, Integer::sum);
    }

    /**
     * @return the first due coordinator timeout whose awaited reply is still awaited (by a node not isolated): TIMEOUT,
     *         counted by whether the round's flow is still short of its quorum or reply level; those gone are discarded
     *         (counted no-op)
     */
    private @Nullable Decision timeoutDue(Choices choices)
    {
        for (java.util.Iterator<DueTimeout> it = timeoutsDue.iterator() ; it.hasNext() ; )
        {
            DueTimeout t = it.next();
            if (t.due > timeClock()) break;
            if (!choices.awaitingReplies.contains(t.awaiting)) { it.remove(); counts.merge("levels timeout no-op", 1, Integer::sum); continue; }
            if (isolated.containsKey(t.awaiting.node())) continue;
            it.remove();
            counts.merge("levels timeout fired " + (isShort(t.round) ? "(short)" : "(not short)"), 1, Integer::sum);
            return Decision.of(t.awaiting, TIMEOUT, "levels timeout fired");
        }
        return null;
    }

    /**
     * Reply fates (R-gaps.md G1): a reply its coordinator does not hear at once, of a round whose fate is DROP, is lost
     * (its replica has processed the request): its awaited reply joins the lost requests, timed out by the tail once
     * nothing else can happen, or (with G6, under EVENTS) after its round's number of events
     * @return the drop, or null if the reply is held (DELIVER)
     */
    private @Nullable Decision replyFate(InFlight reply, Choices choices)
    {
        Round round = parts.round(reply);
        if (round == null || (schedule.replyFateWeights == null && schedule.roundGenes.isEmpty())) return null;
        String key = keyOf(round);
        Schedule.RoundGenes genes = genesOf(key, round.roundKind);
        Schedule.Fate fate = genes.rfate != null ? genes.rfate : schedule.drawnReplyFate(key);
        if (fate != Schedule.Fate.DROP) return null;
        lost.add(requestKey(reply.dst(), reply.requestId()));
        counts.merge("levels reply fate drop " + (isShort(round) ? "(short)" : "(not short)"), 1, Integer::sum);
        if (schedule.timeoutDelayWeights != null || genes.timeoutEvents != null)
        {
            int n = genes.timeoutEvents != null ? genes.timeoutEvents : schedule.drawnTimeout(key);
            for (accord.test.impl.directed.DirectedNetwork.AwaitingReply a : choices.awaitingReplies)
            {
                if (n <= 0 || !a.node().equals(reply.dst()) || a.messageId() != reply.requestId()) continue;
                timeoutsDue.add(new DueTimeout(a, timeClock() + n, orderKey(genes.ordSeed, reply), round));
                timeoutsDue.sort((x, y) -> x.due != y.due ? Long.compare(x.due, y.due) : Long.compare(x.order, y.order));
                break;
            }
        }
        return Decision.of(reply, DROP, "levels reply fate drop");
    }

    /** the coordinators whose next round after PreAccept has been measured (G3's screen) */
    private final Set<Integer> slowPathSeen = new HashSet<>();

    /**
     * (measurement, G3's screen) at a coordinator's first round after its PreAccept, if some of X's electors were
     * marked slow: an Accept with fewer than e + 1 electors' rejections heard in every shard is the fast path
     * abandoned ({@code levels slow abandoned fast path}), and the slow electors whose replies were not yet heard are
     * fast votes pending
     */
    private void slowPathAtNext(Round round)
    {
        if (round.flow.kind != Flow.Kind.COORD || round.ballot != 0 || round.txn != null) return;
        Levels.RoundKind kind = round.roundKind;
        if (kind != Levels.RoundKind.ACCEPT && kind != Levels.RoundKind.COMMIT) return;
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        if (op < 0 || !label.equals("T" + op) || !slowPathSeen.add(op)) return;
        Round xr = coordinatorPreAccept(op);
        if (xr == null || xr.slow.isEmpty()) return;
        accord.primitives.TxnId txnId = context.txnId(op);
        int slowElectors = 0, pending = 0;
        boolean ruledOut = false;
        for (Shard shard : context.shards(op))
        {
            Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
            int rejects = 0;
            for (Id id : shard.nodes)
            {
                if (shard.notInFastPath.contains(id)) continue;
                if (xr.slow.containsKey(id)) { ++slowElectors; if (!xr.replyDelivered.containsKey(id)) ++pending; }
                if (xr.replyDelivered.containsKey(id) && Boolean.FALSE.equals(xr.fastVote.get(id))) ++rejects;
            }
            if (rejects >= params.e + 1) ruledOut = true;
        }
        if (slowElectors == 0) return;
        counts.merge("levels slow next " + (kind == Levels.RoundKind.ACCEPT ? "Accept" : "decision"), 1, Integer::sum);
        if (kind != Levels.RoundKind.ACCEPT || ruledOut) return;
        counts.merge("levels slow abandoned fast path", 1, Integer::sum);
        if (pending > 0) counts.merge("levels slow abandoned fast path with votes pending", 1, Integer::sum);
        counts.merge("levels slow fast votes pending", pending, Integer::sum);
    }

    private long orderKey(long ordSeed, InFlight message)
    {
        Round round = parts.round(message);
        return mixKey(ordSeed ^ mixKey(round == null ? 0 : keyOf(round).hashCode()) ^ message.dst().id);
    }

    /**
     * The catch-up (R-interleaving.md 5, step 3): for each earlier round P with pending messages to nodes outside S's
     * cut, per shard of P's transaction, a level drawn by the keyed draw {@code mix(modeSeed(S), key(P), shard)}; P's
     * pending messages, ranked (electors only for an elector level), are delivered until P's reach in the shard meets
     * the level, each placed before S or with S. Counted per level and P's kind: no-op, short, void, enacted.
     */
    private void catchUp(Event event, Schedule.RoundGenes genes, Set<Id> cut, List<Action> before, List<Action> with)
    {
        Map<Round, List<InFlight>> byRound = new LinkedHashMap<>(), repliesByRound = new LinkedHashMap<>();
        // (levelsCatchUpOwn: only the rounds of S's own transaction are topped up at S's event; rounds of no transaction as before)
        String own = schedule.levelsCatchUpOwn ? Roles.labelOf(event.round) : null;
        for (Map.Entry<InFlight, Long> e : pendingSet.entrySet())
        {
            if (e.getValue() >= event.index || cut.contains(e.getKey().dst())) continue;
            Round round = parts.round(e.getKey());
            if (round == null) continue;
            if (schedule.levelsCatchUpOwn)
            {
                String label = Roles.labelOf(round);
                if (label != null && !label.equals(own)) { counts.merge("levels catch-up skipped (other transaction)", 1, Integer::sum); continue; }
            }
            if (e.getKey().isReply()) repliesByRound.computeIfAbsent(round, ignore -> new ArrayList<>()).add(e.getKey());
            else byRound.computeIfAbsent(round, ignore -> new ArrayList<>()).add(e.getKey());
        }
        replyCatchUp(genes, repliesByRound, before, with);
        for (Map.Entry<Round, List<InFlight>> e : byRound.entrySet())
        {
            Round p = e.getKey();
            String keyP = keyOf(p);
            if (superseded(p, keyP, "out", genes, e.getValue(), before, with)) continue;
            Levels.RoundKind kindP = p.roundKind;
            String label = Roles.labelOf(p);
            int op = label == null ? -1 : opOf(label);
            List<Shard> shards = op < 0 ? null : context.shards(op);
            accord.primitives.TxnId txnId = op < 0 ? null : context.txnId(op);
            Set<InFlight> picked = Collections.newSetFromMap(new IdentityHashMap<>());
            int shardCount = shards == null || shards.isEmpty() ? 1 : shards.size();
            for (int si = 0 ; si < shardCount ; ++si)
            {
                Shard shard = shards == null || shards.isEmpty() ? null : shards.get(si);
                String cu = genes.cu == null ? null : genes.cu.get(keyP + "|out|" + si);
                Levels.Level level = cu != null ? Levels.REACH.parse(cu) : genes.mode == Schedule.Mode.DRAIN ? Levels.Level.ALL
                                   : Levels.REACH.at(pick(catchUpWeights(kindP), unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ ((long) si << 32) ^ 0x5CA7L))));
                String what = "levels catch-up " + kindP + " " + level;
                if (level == Levels.Level.NONE) { counts.merge(what, 1, Integer::sum); continue; }
                List<InFlight> candidates = new ArrayList<>();
                for (InFlight m : e.getValue()) if (!picked.contains(m) && (shard == null || shard.contains(m.dst()))) candidates.add(m);
                int target;
                boolean electors = false;
                if (shard == null)
                {
                    // (a round of no transaction's shards: only ONE and ALL mean anything)
                    target = level == Levels.Level.ALL ? Integer.MAX_VALUE : 1;
                }
                else
                {
                    Levels.Params params = Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
                    Levels.Level effective = level;
                    target = Levels.reach(effective, kindP, params);
                    while (target == Levels.VOID && Levels.REACH.index(effective) > 0)
                    {
                        effective = Levels.REACH.at(Levels.REACH.index(effective) - 1);
                        target = Levels.reach(effective, kindP, params);
                    }
                    if (effective != level) counts.merge(what + " void", 1, Integer::sum);
                    electors = Levels.electorsOnly(effective);
                    if (electors) candidates.removeIf(m -> !shard.isInFastPath(m.dst()));
                }
                int have = 0;
                if (shard != null)
                    for (Id id : shard.nodes)
                        if ((!electors || shard.isInFastPath(id)) && (Roles.witness(p, id) || pickedTo(picked, id))) ++have;
                if (have >= target) { counts.merge(what + " no-op", 1, Integer::sum); continue; }
                candidates.sort((a, b) -> Long.compare(mixKey(genes.modeSeed ^ a.dst().id), mixKey(genes.modeSeed ^ b.dst().id)));
                java.util.function.Predicate<Id> topUpHead = catchUpHead(keyP, si, op, candidates);
                if (topUpHead != null)
                    candidates.sort((a, b) -> Boolean.compare(!topUpHead.test(a.dst()), !topUpHead.test(b.dst()))); // (stable: keyed order within each tier)
                for (InFlight m : candidates)
                {
                    if (have >= target) break;
                    if (holding(m)) continue;
                    picked.add(m);
                    ++have;
                    pendingSet.remove(m);
                    boolean isBefore = unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ m.dst().id ^ 0xBEF0L)) < schedule.placeBeforeChance;
                    (isBefore ? before : with).add(new Action(m, DELIVER, "levels catch-up " + (isBefore ? "before" : "with")));
                }
                counts.merge(what + (have >= target || target == Integer.MAX_VALUE ? " enacted" : " short"), 1, Integer::sum);
            }
        }
    }

    /**
     * The reply catch-up: per earlier round P with pending replies (to a coordinator outside S's cut) and per shard, a
     * level drawn from the reply catch-up weights; P's pending replies are delivered until its coordinator has heard
     * that many in the shard, each placed before or with S
     */
    static final String[] SUPERSEDED = { "LINGER", "DROP", "DELIVER" };

    /**
     * The superseded remainders (R-interleaving.md 14.3 rule B, the user's weights of 2026-11-26): if P's flow has moved
     * on (P is not its flow's latest round), P's pending messages outside S's cut are, by one keyed draw per (S, P) and
     * side, left pending (LINGER: re-decided at later rounds), dropped, or all delivered (DELIVER), by {@link
     * Schedule#supersededWeights} for P's kind and side (lingering and dropping favoured: delivery adds knowledge and so
     * removes ambiguity). Explicit {@code cu.} overrides and DRAIN keep the per-shard levels
     * @return true if handled
     */
    private boolean superseded(Round p, String keyP, String side, Schedule.RoundGenes genes, List<InFlight> messages, List<Action> before, List<Action> with)
    {
        float[] w = schedule.supersededWeights;
        if (w == null || w.length < 9 || genes.mode == Schedule.Mode.DRAIN)
            return false;
        if (genes.cu != null)
            for (String k : genes.cu.keySet()) if (k.startsWith(keyP + "|" + side + "|")) return false;
        if (parts.latestOf(p.flow) == p)
            return false;
        Levels.RoundKind kind = p.roundKind;
        int group = side.equals("rep") ? 2 : kind == Levels.RoundKind.COMMIT || kind == Levels.RoundKind.APPLY ? 1 : 0;
        float[] weights = java.util.Arrays.copyOfRange(w, 3 * group, 3 * group + 3);
        int fate = pick(weights, unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ (side.equals("rep") ? 0x5E9L : 0x5E0L))));
        counts.merge("levels superseded " + side + " " + kind + " " + SUPERSEDED[fate], 1, Integer::sum);
        if (fate == 0)
            return true;
        for (InFlight m : messages)
        {
            if (holding(m)) continue;
            pendingSet.remove(m);
            if (fate == 1) { with.add(new Action(m, Choice.Verb.DROP, "levels superseded drop")); continue; }
            boolean isBefore = unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ m.dst().id ^ 0xBEF0L)) < schedule.placeBeforeChance;
            (isBefore ? before : with).add(new Action(m, DELIVER, "levels superseded " + (isBefore ? "before" : "with")));
        }
        return true;
    }

    private void replyCatchUp(Schedule.RoundGenes genes, Map<Round, List<InFlight>> byRound, List<Action> before, List<Action> with)
    {
        if (schedule.replies != Schedule.Replies.LEVELLED)
            return;
        for (Map.Entry<Round, List<InFlight>> e : byRound.entrySet())
        {
            Round p = e.getKey();
            String keyP = keyOf(p);
            if (superseded(p, keyP, "rep", genes, e.getValue(), before, with)) continue;
            Levels.RoundKind kindP = p.roundKind;
            String label = Roles.labelOf(p);
            int op = label == null ? -1 : opOf(label);
            List<Shard> shards = op < 0 ? null : context.shards(op);
            accord.primitives.TxnId txnId = op < 0 ? null : context.txnId(op);
            int shardCount = shards == null || shards.isEmpty() ? 1 : shards.size();
            Set<InFlight> picked = Collections.newSetFromMap(new IdentityHashMap<>());
            for (int si = 0 ; si < shardCount ; ++si)
            {
                Shard shard = shardCount == 1 && (shards == null || shards.isEmpty()) ? null : shards.get(si);
                String cu = genes.cu == null ? null : genes.cu.get(keyP + "|rep|" + si);
                Levels.Level level = cu != null ? Levels.REPLY.parse(cu) : genes.mode == Schedule.Mode.DRAIN ? Levels.Level.ALL
                                   : Levels.REPLY.at(pick(schedule.replyCatchUpWeights, unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ ((long) si << 32) ^ 0x4E7L))));
                String what = "levels reply catch-up " + level;
                if (level == Levels.Level.NONE) { counts.merge(what, 1, Integer::sum); continue; }
                int target = shard == null ? (level == Levels.Level.ALL ? Integer.MAX_VALUE : 1) : replyTarget(level, kindP, shard, txnId);
                int have = shard != null && p.flow.node != null && shard.contains(p.flow.node) && !p.replyDelivered.containsKey(p.flow.node) ? 1 : 0;
                for (Id id : p.replyDelivered.keySet()) if (shard == null || shard.contains(id)) ++have;
                if (have >= target) { counts.merge(what + " no-op", 1, Integer::sum); continue; }
                List<InFlight> candidates = new ArrayList<>();
                for (InFlight m : e.getValue()) if (!picked.contains(m) && (shard == null || shard.contains(m.src()))) candidates.add(m);
                candidates.sort((a, b) -> Long.compare(mixKey(genes.modeSeed ^ a.src().id), mixKey(genes.modeSeed ^ b.src().id)));
                for (InFlight m : candidates)
                {
                    if (have >= target) break;
                    if (holding(m)) continue;
                    picked.add(m);
                    ++have;
                    pendingSet.remove(m);
                    boolean isBefore = unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ m.src().id ^ 0xBEF1L)) < schedule.placeBeforeChance;
                    (isBefore ? before : with).add(new Action(m, DELIVER, "levels reply catch-up " + (isBefore ? "before" : "with")));
                }
                counts.merge(what + (have >= target || target == Integer.MAX_VALUE ? " enacted" : " short"), 1, Integer::sum);
            }
        }
    }

    /**
     * The composition (R-interleaving.md 2.4, 5 step 2): for each earlier round P with pending messages to members of
     * S's cut, per shard, an inside level drawn by {@code mix(modeSeed(S), key(P), shard)}: P-first deliveries (before
     * S) of P's pending requests to cut members until that many members know P (electors only for the fast-path
     * levels); the rest stay pending, S-first. P's pending replies to a coordinator in the cut: all for ALL, all but
     * one for QUORUM_1, one for ONE, else none.
     */
    private void compose(Event event, Schedule.RoundGenes genes, Set<Id> cut, List<Action> before, Set<String> skip)
    {
        Round s = event.round;
        Levels.RoundKind kindS = s.roundKind;
        Map<Round, List<InFlight>> requests = new LinkedHashMap<>(), replies = new LinkedHashMap<>();
        for (Map.Entry<InFlight, Long> e : pendingSet.entrySet())
        {
            if (e.getValue() >= event.index || !cut.contains(e.getKey().dst())) continue;
            Round p = parts.round(e.getKey());
            if (p == null || p == s || skip.contains(Roles.labelOf(p))) continue;
            (e.getKey().isReply() ? replies : requests).computeIfAbsent(p, ignore -> new ArrayList<>()).add(e.getKey());
        }
        for (Map.Entry<Round, List<InFlight>> e : requests.entrySet())
        {
            Round p = e.getKey();
            String keyP = keyOf(p);
            Levels.RoundKind kindP = p.roundKind;
            String label = Roles.labelOf(p);
            int op = label == null ? -1 : opOf(label);
            List<Shard> shards = op < 0 ? null : context.shards(op);
            accord.primitives.TxnId txnId = op < 0 ? null : context.txnId(op);
            Set<InFlight> picked = Collections.newSetFromMap(new IdentityHashMap<>());
            int shardCount = shards == null || shards.isEmpty() ? 1 : shards.size();
            for (int si = 0 ; si < shardCount ; ++si)
            {
                Shard shard = shards == null || shards.isEmpty() ? null : shards.get(si);
                List<Id> members = new ArrayList<>();
                for (Id id : cut) if (shard == null || shard.contains(id)) members.add(id);
                Levels.Params params = shard == null ? null : Levels.Params.of(shard, txnId == null ? accord.primitives.TxnId.FastPath.Unoptimised : txnId.fastPath());
                String cu = genes.cu == null ? null : genes.cu.get(keyP + "|in|" + si);
                double u = unit(mixKey(genes.modeSeed ^ mixKey(keyP.hashCode()) ^ ((long) si << 32) ^ 0x1C0L));
                Levels.Level level = cu != null ? Levels.INSIDE.parse(cu) : genes.mode == Schedule.Mode.DRAIN ? Levels.Level.ALL
                                    : Levels.INSIDE.at(pick(definedInside(kindS, kindP, params, members.size()), u));
                Levels.Level drawn = level;
                int target = params == null ? (level == Levels.Level.ALL ? members.size() : level == Levels.Level.NONE ? 0 : Levels.VOID)
                                            : Levels.inside(level, kindS, kindP, params, members.size());
                while (target == Levels.VOID)
                {
                    // (void for the pair: fall back to the next lower generic level)
                    level = Levels.INSIDE.index(level) > Levels.INSIDE.index(Levels.Level.QUORUM_1) ? Levels.Level.QUORUM_1 : Levels.INSIDE.index(level) > Levels.INSIDE.index(Levels.Level.ONE) ? Levels.Level.ONE : Levels.Level.NONE;
                    target = level == Levels.Level.NONE ? 0 : level == Levels.Level.ONE ? Math.min(1, members.size()) : Math.max(0, members.size() - 1);
                }
                String what = "levels composition " + kindS + "<" + kindP + " " + drawn;
                if (level != drawn) counts.merge(what + " void", 1, Integer::sum);
                boolean electors = Levels.electorsOnly(level);
                int have = 0;
                for (Id id : members)
                    if ((!electors || shard.isInFastPath(id)) && (Roles.witness(p, id) || pickedTo(picked, id))) ++have;
                if (have >= target) { counts.merge(what + " no-op", 1, Integer::sum); continue; }
                List<InFlight> candidates = new ArrayList<>();
                for (InFlight m : e.getValue())
                    if (!picked.contains(m) && members.contains(m.dst()) && (!electors || shard.isInFastPath(m.dst())) && !holding(m)) candidates.add(m);
                candidates.sort((a, b) -> Long.compare(mixKey(genes.modeSeed ^ a.dst().id), mixKey(genes.modeSeed ^ b.dst().id)));
                for (InFlight m : candidates)
                {
                    if (have >= target) break;
                    picked.add(m);
                    ++have;
                    pendingSet.remove(m);
                    before.add(new Action(m, DELIVER, "levels composition P-first"));
                }
                counts.merge(what + (have >= target ? " enacted" : " short"), 1, Integer::sum);
            }
            int sFirst = 0;
            for (InFlight m : e.getValue()) if (!picked.contains(m)) ++sFirst;
            if (sFirst > 0) counts.merge("levels composition S-first", sFirst, Integer::sum);
        }
        for (Map.Entry<Round, List<InFlight>> e : replies.entrySet())
        {
            Levels.Level level = genes.mode == Schedule.Mode.DRAIN ? Levels.Level.ALL
                                : Levels.INSIDE.at(pick(schedule.insideLevelWeights, unit(mixKey(genes.modeSeed ^ mixKey(keyOf(e.getKey()).hashCode()) ^ 0x1C1L))));
            List<InFlight> list = e.getValue();
            int n = level == Levels.Level.ALL ? list.size() : level == Levels.Level.QUORUM_1 ? list.size() - 1 : level == Levels.Level.ONE ? 1 : 0;
            list.sort((a, b) -> Long.compare(mixKey(genes.modeSeed ^ a.src().id), mixKey(genes.modeSeed ^ b.src().id)));
            for (int i = 0 ; i < Math.min(n, list.size()) ; ++i)
            {
                pendingSet.remove(list.get(i));
                before.add(new Action(list.get(i), DELIVER, "levels composition reply P-first"));
            }
        }
    }

    /** @return true if the recovery flow has the suspect feature (R-interleaving.md 4.5): keyed by its label */
    boolean isSuspect(SFlow flow)
    {
        String explicit = schedule.suspectGenes.get(flow.genes.label());
        if (explicit != null)
            return !explicit.equals("off");
        return schedule.suspectChance > 0 && unit(mixKey(schedule.levelsSeed ^ mixKey(flow.genes.label().hashCode()) ^ 0x5A5L)) < schedule.suspectChance;
    }

    /**
     * @return true once the transaction's PreAccept has reached SUSPECT_FAST (ONE where void) electors in every shard
     *         that can vote its t0 (no later conflict first; X's coordinator not counted if privileged, as it must be
     *         outside the recovery's quorum)
     */
    private boolean suspectLevelReached(int op)
    {
        List<Shard> shards = context.shards(op);
        accord.primitives.TxnId txnId = context.txnId(op);
        if (shards == null || shards.isEmpty() || txnId == null || !preAcceptSent(op))
            return false;
        String x = "T" + op;
        for (Shard shard : shards)
        {
            Levels.Params params = Levels.Params.of(shard, txnId.fastPath());
            int target = params.suspectFast();
            if (target == Levels.VOID) target = 1;
            Id xCoordinator = context.coordinator(op);
            int have = 0;
            for (Id id : shard.nodes)
                if (shard.isInFastPath(id) && roles.voted(x, id) && !(params.priv == 1 && id.equals(xCoordinator)) && !laterFirst(op, txnId, id)) ++have;
            if (have < target) return false;
        }
        return true;
    }

    /**
     * @return true if a later conflicting transaction's PreAccept reached the node before X's (or X's not at all), so
     *         that the node cannot vote X's t0 (QuorumAudit's hidden dissent, R-interleaving.md 2.2)
     */
    private boolean laterFirst(int op, accord.primitives.TxnId txnId, Id node)
    {
        long x = roles.firstReached("T" + op, Levels.RoundKind.PRE_ACCEPT, node);
        for (int other = 0 ; other < context.txnCount() ; ++other)
        {
            accord.primitives.TxnId y = context.txnId(other);
            if (other == op || y == null || y.compareTo(txnId) <= 0 || !(y.kind().witnesses(txnId) || txnId.kind().witnesses(y))) continue;
            long at = roles.firstReached("T" + other, Levels.RoundKind.PRE_ACCEPT, node);
            if (at != Long.MAX_VALUE && at < x) return true;
        }
        return false;
    }

    /**
     * The suspect feature's cut (R-interleaving.md 4.5), for a suspect recovery's first BEGIN round: per shard of X, a
     * variant drawn (keyed by the flow's label and the shard; void variants renormalised away, counted) gives k fast
     * votes; the cut is the rank [NON_ELECTOR; ELECTOR voted X (no later conflict first), up to k; the other electors],
     * filled to r, X's coordinator excluded if privileged; P-first deliveries of X's pending PreAccepts top the voters
     * up to k (added to {@code before}). X's rounds get no other composition ({@code skip}), and the round's reply level
     * is QUORUM. Counted per variant: drawn, void, enacted (k fast votes in a cut of r, X's coordinator outside it if
     * privileged) or partial, the predicted state, and for FALSE_SUSPECT whether enough dissent lies outside the cut.
     * @return the cut, or null if the round does not get the feature
     */
    private @Nullable Set<Id> suspectCut(Event event, Round round, List<InFlight> requests, Schedule.RoundGenes genes, List<Action> before, Set<String> skip)
    {
        if (schedule.suspectChance <= 0 || round.roundKind != Levels.RoundKind.RECOVER)
            return null;
        SFlow flow = flowOf(round.flow);
        if (flow == null || flow.genes.type != Schedule.FlowType.REC || !isSuspect(flow) || suspectBegun.contains(flow))
            return null;
        int op = flow.genes.op;
        String x = "T" + op;
        if (!x.equals(Roles.labelOf(round)))
            return null;
        List<Shard> shards = context.shards(op);
        accord.primitives.TxnId txnId = context.txnId(op);
        if (shards == null || shards.isEmpty() || txnId == null)
            return null;
        suspectBegun.add(flow);
        suspectRounds.add(round);
        skip.add(x);
        Set<Id> recipients = new HashSet<>();
        for (InFlight message : requests) recipients.add(message.dst());
        Id self = round.flow.node;
        Set<Id> cut = new HashSet<>();
        if (self != null) cut.add(self);
        // X's pending PreAccepts, by destination
        Map<Id, InFlight> pendingPreAccept = new HashMap<>();
        for (Map.Entry<InFlight, Long> e : pendingSet.entrySet())
        {
            if (e.getValue() >= event.index || e.getKey().isReply()) continue;
            Round p = parts.round(e.getKey());
            if (p != null && x.equals(Roles.labelOf(p)) && p.roundKind == Levels.RoundKind.PRE_ACCEPT)
                pendingPreAccept.putIfAbsent(e.getKey().dst(), e.getKey());
        }
        Id xCoordinator = context.coordinator(op);
        Levels.Level[] variants = Levels.INFERENCE.values();
        Set<Id> covered = new HashSet<>();
        for (int si = 0 ; si < shards.size() ; ++si)
        {
            Shard shard = shards.get(si);
            Levels.Params params = Levels.Params.of(shard, txnId.fastPath());
            boolean[] present = new boolean[variants.length];
            int[] ks = new int[variants.length];
            for (Levels.Level v : variants)
            {
                ks[Levels.INFERENCE.index(v)] = Levels.suspectVotes(v, params, params.r);
                present[Levels.INFERENCE.index(v)] = ks[Levels.INFERENCE.index(v)] != Levels.VOID;
            }
            int raw = pick(schedule.suspectWeights, suspectDraw(flow, si));
            int drawn = suspectVariant(flow, si, params);
            if (!present[raw]) counts.merge("levels suspect void " + variants[raw], 1, Integer::sum);
            List<Id> members = new ArrayList<>();
            for (Id id : recipients) if (shard.contains(id)) members.add(id);
            if (self != null && shard.contains(self) && !members.contains(self)) members.add(self);
            covered.addAll(members);
            if (drawn < 0 || members.isEmpty()) { counts.merge("levels suspect void all", 1, Integer::sum); cut.addAll(members); continue; }
            Levels.Level variant = variants[drawn];
            int k = ks[drawn];
            String what = "levels suspect " + variant;
            counts.merge(what + " drawn", 1, Integer::sum);
            boolean excludeCoordinator = params.priv == 1;
            java.util.function.Predicate<Id> nonElector = id -> !shard.isInFastPath(id);
            java.util.function.Predicate<Id> voter = id -> shard.isInFastPath(id) && roles.voted(x, id) && !laterFirst(op, txnId, id);
            java.util.function.Predicate<Id> convertible = id -> shard.isInFastPath(id) && !roles.voted(x, id) && pendingPreAccept.containsKey(id) && !laterFirst(op, txnId, id);
            int size = 0, voters = 0;
            for (Id id : members) if (cut.contains(id)) { ++size; if (voter.test(id)) ++voters; }
            List<Id> candidates = new ArrayList<>();
            for (Id id : members) if (!cut.contains(id) && !(excludeCoordinator && id.equals(xCoordinator))) candidates.add(id);
            List<Id> ranked = Roles.rank(candidates, List.of(), genes.cutSeed);
            for (Id id : ranked) if (size < params.r && nonElector.test(id)) { cut.add(id); ++size; }
            for (Id id : ranked) if (size < params.r && voters < k && !cut.contains(id) && voter.test(id)) { cut.add(id); ++size; ++voters; }
            int conversions = Math.max(0, k - voters);
            // the other electors (rejects): convertible ones first if the voters need a top-up, else last
            List<Id> rejects = new ArrayList<>();
            for (Id id : ranked) if (!cut.contains(id) && !voter.test(id) && !nonElector.test(id)) rejects.add(id);
            rejects.sort((a, b) -> Boolean.compare(conversions > 0 ? !convertible.test(a) : convertible.test(a), conversions > 0 ? !convertible.test(b) : convertible.test(b)));
            for (Id id : rejects) if (size < params.r) { cut.add(id); ++size; }
            boolean rejectsShort = false;
            for (Id id : ranked) if (size < params.r && !cut.contains(id)) { cut.add(id); ++size; rejectsShort = true; if (voter.test(id)) ++voters; }
            // the top-up: X's PreAccept P-first at members of the cut, until k vote
            for (Id id : members)
            {
                if (voters >= k) break;
                if (!cut.contains(id) || !convertible.test(id)) continue;
                InFlight m = pendingPreAccept.remove(id);
                pendingSet.remove(m);
                before.add(new Action(m, DELIVER, "levels suspect P-first"));
                ++voters;
                counts.merge("levels suspect top-up", 1, Integer::sum);
            }
            // the predicted state (by deliveries, as QuorumAudit): voters accept, the cut's other electors reject
            int electorsInQ = 0;
            for (Id id : members) if (cut.contains(id) && shard.isInFastPath(id)) ++electorsInQ;
            boolean coordinatorInQ = cut.contains(xCoordinator) && shard.contains(xCoordinator);
            int accepts = voters + (params.priv == 1 && !coordinatorInQ && voters > 0 ? 1 : 0);
            Levels.State state = params.priv == 1 && coordinatorInQ ? Levels.State.REJECT : Levels.state(params, accepts, electorsInQ - voters);
            boolean exact = voters == k && size == params.r && !(params.priv == 1 && coordinatorInQ);
            counts.merge(what + (exact ? " enacted" : voters < k ? " partial (too few voters)" : rejectsShort ? " partial (too few rejects)" : " partial (short)"), 1, Integer::sum);
            counts.merge(what + " state " + state, 1, Integer::sum);
            if (variant == Levels.Level.FALSE_SUSPECT)
            {
                int dissent = 0;
                for (Id id : shard.nodes) if (shard.isInFastPath(id) && !cut.contains(id) && laterFirst(op, txnId, id)) ++dissent;
                counts.merge(what + (dissent >= params.e + 1 - (electorsInQ - voters) ? " dissent held" : " dissent lacking"), 1, Integer::sum);
            }
        }
        for (Id id : recipients) if (!covered.contains(id)) cut.add(id);
        return cut;
    }

    // ---- anchors (R-interleaving.md 4.4; step 6) ----

    /**
     * A flow's anchor: it starts at the first moment transaction {@code op}'s rounds of the kind have been sent
     * ({@code s}), delivered ({@code d}) or replied to ({@code r}) at the level in some shard (or every shard, if
     * {@code all}); a null kind waits for the transaction to complete. Text: {@code T<op>/<PA|AC|CM|AP|END>:<s|d|r>:<level>:<any|all>}.
     */
    static final class Anchor
    {
        final int op;
        final @Nullable Levels.RoundKind kind;
        final char side;
        final Levels.Level level;
        final boolean all;
        /** if non-negative, the one shard (by index in the transaction's shard order) the level must be met in */
        final int shard;

        Anchor(int op, @Nullable Levels.RoundKind kind, char side, Levels.Level level, boolean all)
        {
            this(op, kind, side, level, all, -1);
        }

        /**
         * for a coordinator's anchor drawn by keys ({@code op} negative until resolved, see {@link #resolved}): the unit
         * of its draw among the candidates, and whether they are the earlier transactions sharing no key with its own
         * (text {@code T?<unit>} or {@code T?<unit>u}); NaN if {@code op} is explicit
         */
        final double opUnit;
        final boolean unrelated;
        /** the kind's ballot qualifier ({@code AC+}, {@code CM+}): a round of the kind at a recovery ballot (> 0) only */
        boolean recovered;
        /**
         * a recovery's anchor drawn on another transaction Y's recovery rounds (R-interleaving.md 15, addition 1):
         * {@code op} negative until resolved among the transactions sharing a key with X that have a planned recovery
         * (text {@code T?<unit>o}); if there is none, the anchor is void and the recovery's own draw applies
         */
        boolean other;
        /**
         * (R59, the relation gene's compilation 3) the point on the transaction's rounds of the kind by any flow, as the
         * oracle sees its decision: a COMMIT point also counts Apply deliveries, and it can no longer be reached only once
         * the transaction is complete (text: kind suffix {@code *})
         */
        boolean anyFlow;

        Anchor(int op, @Nullable Levels.RoundKind kind, char side, Levels.Level level, boolean all, int shard)
        {
            this(op, kind, side, level, all, shard, Double.NaN, false);
        }

        Anchor(int op, @Nullable Levels.RoundKind kind, char side, Levels.Level level, boolean all, int shard, double opUnit, boolean unrelated)
        {
            this.op = op; this.kind = kind; this.side = side; this.level = level; this.all = all; this.shard = shard;
            this.opUnit = opUnit; this.unrelated = unrelated;
        }

        /** @return this anchor with other kind, side, level and scope (its transaction, or its draw, kept) */
        Anchor with(@Nullable Levels.RoundKind kind, char side, Levels.Level level, boolean all, int shard)
        {
            Anchor a = new Anchor(op, kind, side, level, all, shard, opUnit, unrelated);
            a.recovered = recovered && (kind == Levels.RoundKind.ACCEPT || kind == Levels.RoundKind.COMMIT);
            a.other = other;
            a.anyFlow = anyFlow;
            return a;
        }

        Anchor recovered(boolean recovered)
        {
            this.recovered = recovered;
            return this;
        }

        /**
         * @return for an anchor on another transaction's recovery rounds, the anchor on a concrete Y: among the other
         *         transactions sharing a key with X's that have a planned recovery, by its unit; null if none (void)
         */
        @Nullable Anchor resolvedOther(ScheduleContext context, Schedule schedule, int x)
        {
            int[] own = context.keys(x);
            java.util.TreeSet<Integer> pool = new java.util.TreeSet<>();
            // (on Y's recovery rounds: Y among those with a planned recovery; on Y's coordinator rounds: any other)
            for (Schedule.FlowGenes f : schedule.flows)
                if (f.type == (recovered ? Schedule.FlowType.REC : Schedule.FlowType.COORD) && f.op != x && f.op < context.txnCount() && (own == null || sharesKey(own, context.keys(f.op)))) pool.add(f.op);
            if (pool.isEmpty())
                return null;
            List<Integer> ys = new ArrayList<>(pool);
            Anchor a = new Anchor(ys.get(Math.min(ys.size() - 1, (int) (opUnit * ys.size()))), kind, side, level, all, shard);
            a.recovered = recovered;
            return a;
        }

        boolean isDrawnByKeys()
        {
            return !Double.isNaN(opUnit);
        }

        /**
         * @return the anchor on a concrete transaction: for one drawn by keys, among the transactions before {@code y}
         *         sharing a key with it (or, if {@link #unrelated}, sharing none), all of them if there are none such
         *         ({@code what}, if given, counts which); at one key, every earlier one, so the legacy draw
         */
        Anchor resolved(ScheduleContext context, int y, @Nullable Map<String, Integer> what)
        {
            if (!isDrawnByKeys() || other)
                return this;
            int[] own = context.keys(y);
            List<Integer> pool = new ArrayList<>();
            for (int x = 0 ; x < y ; ++x)
                if (own == null || sharesKey(own, context.keys(x)) != unrelated) pool.add(x);
            String count = unrelated ? "unrelated" : "related";
            if (pool.isEmpty())
            {
                for (int x = 0 ; x < y ; ++x) pool.add(x);
                count += " (none: any)";
            }
            if (what != null) what.merge("levels anchor coordinator keys " + count, 1, Integer::sum);
            int x = pool.isEmpty() ? 0 : pool.get(Math.min(pool.size() - 1, (int) (opUnit * pool.size())));
            return new Anchor(x, kind, side, level, all, shard).recovered(recovered);
        }

        static boolean sharesKey(int[] a, @Nullable int[] b)
        {
            if (b == null) return true;
            for (int i : a) for (int j : b) if (i == j) return true;
            return false;
        }

        static final String[] KINDS = { "PA", "AC", "CM", "AP" };

        String spec()
        {
            return (isDrawnByKeys() ? "T?" + opUnit + (other ? "o" : unrelated ? "u" : "") : "T" + op) + '/' + (kind == null ? "END" : KINDS[kind.ordinal()] + (recovered ? "+" : "") + (anyFlow ? "*" : "")) + ':' + side + ':' + level + ':' + (shard >= 0 ? "s" + shard : all ? "all" : "any");
        }

        static Anchor parse(String spec)
        {
            int slash = spec.indexOf('/');
            String[] f = spec.substring(slash + 1).split(":");
            Levels.RoundKind kind = null;
            boolean anyFlow = f[0].endsWith("*");
            String k0 = anyFlow ? f[0].substring(0, f[0].length() - 1) : f[0];
            boolean recovered = k0.endsWith("+");
            String k = recovered ? k0.substring(0, k0.length() - 1) : k0;
            for (int i = 0 ; i < KINDS.length ; ++i) if (KINDS[i].equals(k)) kind = Levels.RoundKind.values()[i];
            int shard = f[3].startsWith("s") ? Integer.parseInt(f[3].substring(1)) : -1;
            String op = spec.substring(1, slash);
            if (op.startsWith("?"))
            {
                boolean unrelated = op.endsWith("u"), other = op.endsWith("o");
                double unit = Double.parseDouble(op.substring(1, op.length() - (unrelated || other ? 1 : 0)));
                Anchor a = new Anchor(-1, kind, f[1].charAt(0), Levels.REACH.parse(f[2]), f[3].equals("all"), shard, unit, unrelated).recovered(recovered);
                a.other = other;
                return a;
            }
            Anchor a = new Anchor(Integer.parseInt(op), kind, f[1].charAt(0), Levels.REACH.parse(f[2]), f[3].equals("all"), shard).recovered(recovered);
            a.anyFlow = anyFlow;
            return a;
        }
    }

    /**
     * One anchor vocabulary (R-simplify.md P6): a point of a round's progress, "once round R (of kind {@code kind}, null
     * for the flow's end) has reached {@code level} on side s (sent), d (delivered), r (replied) or e (ended)"; for
     * the other transaction's recovery rounds the kind is qualified {@code +} (a recovery ballot), and the fetch phases'
     * last point requires every shard. Named as anchor specs are ({@code PA:d:QUORUM}). The uses (recovery starts,
     * node faults, coordinator starts, other-transaction recovery anchors, fetch phases) each admit a subset in their
     * weights' order ({@link AnchorSet}). (A crash point is the same notion on the flow's own round k on the reply side,
     * and a heal "n round events after its fault": their encodings are kept until the re-baselining, as the heal's delay
     * is drawn from a position.)
     */
    static final class AnchorPoint
    {
        final @Nullable Levels.RoundKind kind;
        final char side;
        final Levels.Level level;
        final boolean recovered, all;

        AnchorPoint(@Nullable Levels.RoundKind kind, char side, Levels.Level level, boolean recovered, boolean all)
        {
            this.kind = kind; this.side = side; this.level = level; this.recovered = recovered; this.all = all;
        }

        String name()
        {
            return (kind == null ? "END" : Anchor.KINDS[kind.ordinal()] + (recovered ? "+" : "")) + ':' + side + ':' + level + (all ? ":all" : "");
        }
    }

    static AnchorPoint point(@Nullable Levels.RoundKind kind, char side, Levels.Level level) { return new AnchorPoint(kind, side, level, false, false); }

    /** a use's anchor points, in its weights' order */
    static final class AnchorSet implements Schedule.Vocabulary
    {
        final String name;
        final AnchorPoint[] points;

        AnchorSet(String name, AnchorPoint... points) { this.name = name; this.points = points; }

        AnchorPoint at(int i) { return points[i]; }
        public int size() { return points.length; }

        public int indexOf(String token)
        {
            for (int i = 0 ; i < points.length ; ++i)
                if (points[i].name().equals(token)) return i;
            throw new IllegalArgumentException(token + " is not a " + name + " anchor");
        }
    }

    /** the recoveries' anchors on their own transaction's rounds (also the node faults'), in {@link Schedule.Options#recoveryAnchorWeights}' order */
    static final AnchorSet RECOVERY_ANCHORS = new AnchorSet("recovery",
        point(Levels.RoundKind.PRE_ACCEPT, 's', Levels.Level.NONE), point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.SUSPECT_FAST),
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.FAST), point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.ONE),
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.QUORUM), point(Levels.RoundKind.PRE_ACCEPT, 'r', Levels.Level.QUORUM),
        point(Levels.RoundKind.ACCEPT, 'd', Levels.Level.ONE), point(Levels.RoundKind.ACCEPT, 'd', Levels.Level.QUORUM_1),
        point(Levels.RoundKind.COMMIT, 'd', Levels.Level.ONE), point(Levels.RoundKind.COMMIT, 'd', Levels.Level.QUORUM_1),
        point(Levels.RoundKind.APPLY, 'd', Levels.Level.ONE));
    /** the coordinators' anchors on an earlier transaction's rounds, in {@link Schedule.Options#coordinatorAnchorWeights}' order */
    static final AnchorSet COORDINATOR_ANCHORS = new AnchorSet("coordinator",
        point(Levels.RoundKind.PRE_ACCEPT, 's', Levels.Level.NONE), point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.ONE),
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.QUORUM_1), point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.FAST),
        point(Levels.RoundKind.COMMIT, 'd', Levels.Level.ONE), point(null, 'e', Levels.Level.NONE),
        // (drawn only where coordinatorAnchorWeights has a seventh weight: X's PreAccept delivered to a slow quorum)
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.QUORUM));

    final Map<SFlow, Anchor> anchorOf = new IdentityHashMap<>();
    /** the relation genes (null until first needed, and always while off: {@link Relations#on}) */
    private @Nullable Relations relations;
    /** the run's holds (null until first needed; see {@link Relations#holds}) and the messages held, in the order held */
    private @Nullable List<Relations.Hold> holds;
    private final Map<InFlight, Relations.Hold> heldBy = new LinkedHashMap<>();
    /** (R74) the call at which each message of an AFTER_FETCH hold was held */
    private final Map<InFlight, Long> heldAt = new HashMap<>();

    private List<Relations.Hold> holds()
    {
        if (holds == null)
        {
            holds = Relations.holds(schedule, counts);
            if (Relations.on(schedule)) holds.addAll(relations().holds);
        }
        return holds;
    }

    private @Nullable SFlow flowLabelled(String label)
    {
        for (SFlow f : flows) if (f.genes.label().equals(label)) return f;
        return null;
    }

    /** @return the hold's state for the recipient: 1 met (its release flow's round of its kind, e.g. R's BeginRecovery/BeginInvalidation, reached it), 0 live, -1 ended unmet */
    private int holdState(Relations.Hold h, Id to)
    {
        return holdState(h, to, -1);
    }

    /** @param since the call the message was held at (-1 at the event: an AFTER_FETCH hold is then live unless X is complete) */
    private int holdState(Relations.Hold h, Id to, long since)
    {
        if (h.afterFetch)
        {
            if (context.isComplete(h.releaseOp)) return -1;
            return since >= 0 && fetchAnsweredSince(h.releaseOp, to, since) ? 1 : 0;
        }
        if (h.releaseAnchor != null)
            return reached(h.releaseAnchor, "hold") != null ? 1 : never(h.releaseAnchor, null) ? -1 : 0;
        SFlow r = flowLabelled(h.releaseFlow);
        if (r == null) return -1;
        boolean opened = false;
        for (Round round : parts.roundsOf("T" + h.releaseOp, h.releaseKind))
        {
            if (flowOf(round.flow) != r) continue;
            opened = true;
            if (Roles.witness(round, to)) return 1;
        }
        if (r.crashed || context.isComplete(h.releaseOp)) return -1;
        if (!opened) return 0;
        for (InFlight m : inFlightNow)
        {
            if (m.isReply() || !m.dst().equals(to)) continue;
            Round p = parts.round(m);
            if (p != null && p.roundKind == h.releaseKind && flowOf(p.flow) == r) return 0;
        }
        return -1;
    }

    /** @return whether the hold's release flow (R) has a round of its release kind delivered to the node (measurement, R74) */
    private boolean releaseFlowReached(Relations.Hold h, Id to)
    {
        SFlow r = flowLabelled(h.releaseFlow);
        if (r == null) return false;
        for (Round round : parts.roundsOf("T" + h.releaseOp, h.releaseKind))
            if (flowOf(round.flow) == r && Roles.witness(round, to)) return true;
        return false;
    }

    /** @return whether a reply to a fetch of the transaction run at the node (an AUX round of a Waiting or Home flow there) reached it after the call (R74) */
    private boolean fetchAnsweredSince(int op, Id node, long since)
    {
        for (Round round : parts.roundsOf("T" + op, Levels.RoundKind.AUX))
        {
            if (!node.equals(round.flow.node) || (round.flow.kind != Flow.Kind.WAITING && round.flow.kind != Flow.Kind.HOME)) continue;
            for (long at : round.replyDelivered.values()) if (at > since) return true;
        }
        return false;
    }

    /** @return whether the round is an invalidation holder's for the hold (R74): of its transaction, not of R's flow, after a BeginInvalidation of its flow */
    private boolean invalidationHolds(Relations.Hold h, Round round, @Nullable SFlow sf)
    {
        if (sf != null && sf == flowLabelled(h.releaseFlow)) return false;
        if (!("T" + h.releaseOp).equals(Roles.labelOf(round))) return false;
        for (Round r : parts.roundsOf("T" + h.releaseOp, Levels.RoundKind.RECOVER))
            if (r.flow == round.flow && r.kind.startsWith("BEGIN_INVALIDAT") && r.sentAt <= round.sentAt) return true;
        return false;
    }

    /** @return true if the request is held by a live hold (and marks it), at its round's event (see {@link #open}) */
    private boolean holdAtEvent(Round round, InFlight message, Set<Id> cut)
    {
        if (holds().isEmpty() || message.dst().equals(round.flow.node)) return false;
        SFlow sf = flowOf(round.flow);
        String label = sf == null ? null : sf.genes.label();
        for (Relations.Hold h : holds)
        {
            if (h.kind != round.roundKind || (!h.all && cut.contains(message.dst()))) continue;
            if (h.invalidation ? !invalidationHolds(h, round, sf) : !h.holder.equals(label)) continue;
            if (h.onlyReachedBy != null && !roles.voted(h.onlyReachedBy, message.dst())) continue;
            if (h.onlyNode != null && !h.onlyNode.equals(message.dst())) continue;
            if (holdState(h, message.dst()) != 0) continue;
            heldBy.put(message, h);
            if (h.afterFetch) heldAt.put(message, parts.call());
            if (h.invalidation) counts.merge("hold held by invalidation " + Anchor.KINDS[h.kind.ordinal()], 1, Integer::sum);
            counts.merge("hold held " + Anchor.KINDS[h.kind.ordinal()] + (cut.contains(message.dst()) ? " (cut)" : " (rest)"), 1, Integer::sum);
            return true;
        }
        return false;
    }

    /** @return a held message whose hold is met, to deliver now; the live ones are added to {@link #reserved} (no rule releases them) */
    private @Nullable InFlight holdsAtDecision()
    {
        InFlight met = null;
        for (java.util.Iterator<Map.Entry<InFlight, Relations.Hold>> it = heldBy.entrySet().iterator() ; it.hasNext() ; )
        {
            Map.Entry<InFlight, Relations.Hold> e = it.next();
            InFlight m = e.getKey();
            if (!pendingSet.containsKey(m) || !inFlightSet.contains(m)) { it.remove(); continue; }
            Long since = e.getValue().afterFetch ? heldAt.get(m) : null;
            int state = holdState(e.getValue(), m.dst(), since == null ? -1 : since);
            if (state == 1 && met == null) { it.remove(); heldAt.remove(m); met = m; if (e.getValue().afterFetch) { counts.merge("hold released after fetch", 1, Integer::sum); counts.merge("hold released after fetch, R " + (releaseFlowReached(e.getValue(), m.dst()) ? "at" : "not at") + " the recipient", 1, Integer::sum); } continue; }
            if (state == -1) { it.remove(); counts.merge("hold released unmet", 1, Integer::sum); noteHeldRelease(m, "unmet"); continue; }
            if (state == 0)
            {
                if (reserved == null) reserved = Collections.newSetFromMap(new IdentityHashMap<>());
                reserved.add(m);
            }
        }
        return met;
    }

    /** @return true if the message is held by a live hold (composition, catch-up, older-first and superseded leave it) */
    private boolean holding(InFlight m)
    {
        return !heldBy.isEmpty() && heldBy.containsKey(m);
    }

    /** the relation heads of the round whose cut is being drawn (see {@link #open}) */
    private @Nullable Map<Integer, List<java.util.function.Predicate<Id>>> relationHeadsNow;

    private Relations relations()
    {
        if (relations == null)
        {
            relations = new Relations(schedule, context, counts);
            relations.rolesSupplier = () -> roles;
            relations.compute();
        }
        return relations;
    }

    /** (measurement, while the relation gene is on) per planned recovery's label, how it started: reached, fallback early, suspect level, fallback quiescence (absent: not started, or by another path) */
    public final Map<String, String> relationStarts = new HashMap<>();

    /**
     * (measurement, R58) at L's first decision round, for each LATE gene on L: how L's PreAccept repliers knew X before
     * L's PreAccept reached them (counted {@code relation trace ...}): not at all, as X's node, by X's PreAccept, or by
     * another of X's rounds (by kind and flow kind); and whether L's coordinator is X's
     */
    private final Set<Integer> relationTraced = new HashSet<>(), relationTracedE = new HashSet<>();

    /** (measurement, R58) at E's first Accept, for each EARLY_ABOVE_DEP gene on E: how many of E's PreAccept repliers X's PreAccept had reached first */
    private void relationTraceEarly(int e)
    {
        for (Relations.Request r : relations.requests)
        {
            if (r.partner != e || r.anchor == null || r.value != Relations.Value.EARLY_ABOVE_DEP) continue;
            int first = 0, repliers = 0;
            for (Round pa : parts.roundsOf("T" + e, Levels.RoundKind.PRE_ACCEPT))
            {
                if (pa.flow.kind != Flow.Kind.COORD || pa.ballot != 0) continue;
                for (Id v : pa.replied.keySet())
                {
                    ++repliers;
                    if (roles.firstReached("T" + r.x, Levels.RoundKind.PRE_ACCEPT, v) < Roles.witnessedAt(pa, v)) ++first;
                }
            }
            counts.merge("relation trace EARLY_ABOVE_DEP E's repliers X reached first " + (first == 0 ? "none" : first == repliers ? "all" : "some"), 1, Integer::sum);
        }
    }

    /** (measurement, R60) per held request released, by its flow's label, round kind and recipient: how it was released */
    private final Map<String, String> heldReleases = new HashMap<>();

    private void noteHeldRelease(InFlight m, String why)
    {
        if (relations == null) return;
        Round p = parts.round(m);
        SFlow sf = p == null ? null : flowOf(p.flow);
        if (sf != null) heldReleases.putIfAbsent(sf.genes.label() + ' ' + p.roundKind + ' ' + m.dst(), why);
    }

    private void relationTrace(int l)
    {
        for (Relations.Request r : relations.requests)
        {
            if (r.partner != l || r.anchor == null || !r.value.late() || r.value.needsThird()) continue;
            String xl = "T" + r.x, what = "relation trace " + r.value + ' ';
            Id xNode = context.coordinator(r.x), lNode = context.coordinator(l);
            counts.merge(what + "L's coordinator " + (lNode.equals(xNode) ? "is X's" : "is not X's"), 1, Integer::sum);
            Set<String> how = new java.util.TreeSet<>();
            // (R60: also L's Accept repliers, whose replies add deps too, and for X's held PreAccept how it was released)
            List<Round> lrounds = new ArrayList<>(parts.roundsOf("T" + l, Levels.RoundKind.PRE_ACCEPT));
            lrounds.addAll(parts.roundsOf("T" + l, Levels.RoundKind.ACCEPT));
            for (Round pa : lrounds)
            {
                if (pa.flow.kind != Flow.Kind.COORD || pa.ballot != 0) continue;
                String in = pa.roundKind == Levels.RoundKind.ACCEPT ? "AC: " : "";
                for (Id v : pa.replied.keySet())
                {
                    long at = Roles.witnessedAt(pa, v);
                    if (v.equals(xNode))
                    {
                        // (R61: and whether L's request to X's node was held, and how released)
                        SFlow lf = flowOf(pa.flow);
                        String held = lf == null ? null : heldReleases.get(lf.genes.label() + ' ' + pa.roundKind + ' ' + v);
                        how.add(in + "X's node" + (held == null ? " (not held)" : " (held, released " + held + ")"));
                        continue;
                    }
                    for (Levels.RoundKind k : KIND_ORDER)
                        for (Round xr : parts.roundsOf(xl, k))
                            if (Roles.witnessedAt(xr, v) < at)
                            {
                                SFlow xf = flowOf(xr.flow);
                                String held = xf == null ? null : heldReleases.get(xf.genes.label() + ' ' + xr.roundKind + ' ' + v);
                                how.add(in + xr.flow.kind + " " + xr.kind + (held == null ? "" : " (held, released " + held + ")"));
                            }
                    for (Round xr : parts.roundsOf(xl, Levels.RoundKind.RECOVER))
                        if (Roles.witnessedAt(xr, v) < at) how.add(in + xr.flow.kind + " " + xr.kind);
                }
            }
            if (how.isEmpty()) how.add("none (L's voters lacked X when reached)");
            for (String h : how) counts.merge(what + "voter knew X by " + h, 1, Integer::sum);
        }
    }

    private final Set<String> crashExempted = new HashSet<>();

    /**
     * (R59, option relPartnerNoCrash) @return true if the flow is a coordinator whose transaction a relation gene needs
     *         decided (LATE_BLIND_DECIDED's and BRIDGE's L, EARLY_COMMITTED_BLIND's E), so its crash is not enacted
     */
    private boolean crashExempt(SFlow flow)
    {
        if (!schedule.relPartnerNoCrash || relations == null || flow.genes.type != Schedule.FlowType.COORD) return false;
        for (Relations.Request r : relations.requests)
        {
            if (r.anchor == null || r.partner != flow.genes.op) continue;
            if (r.value != Relations.Value.LATE_BLIND_DECIDED && r.value != Relations.Value.BRIDGE && r.value != Relations.Value.EARLY_COMMITTED_BLIND) continue;
            if (crashExempted.add(flow.genes.label())) counts.merge("relation crash exempt " + r.value, 1, Integer::sum);
            return true;
        }
        return false;
    }

    /** the recoveries whose relation partner's TxnId order has been checked */
    private final Set<String> relationOrderChecked = new HashSet<>();

    /**
     * (R57, D.3) @return R's relation anchor, updated: once X and the partner are issued, re-resolved to a partner in
     *         the requested TxnId order if inverted; and, when the partner's coordinator can no longer reach the point
     *         (crashed or complete), the same point on its recovery rounds if a live planned recovery of it remains
     */
    private Anchor relationAnchorUpdate(SFlow flow, Anchor anchor)
    {
        String label = flow.genes.label();
        Relations.Request r = relations.anchoring(label);
        if (r == null) return anchor;
        if (!relationOrderChecked.contains(label) && context.txnId(r.x) != null && context.txnId(r.partner) != null)
        {
            relationOrderChecked.add(label);
            boolean later = context.txnId(r.partner).compareTo(context.txnId(r.x)) > 0;
            if (later == r.value.late()) counts.merge("relation partner order as requested", 1, Integer::sum);
            else
            {
                Relations.Request again = relations.reresolve(r, flow.genes);
                counts.merge("relation partner order inverted " + (again != null ? "re-resolved" : "kept"), 1, Integer::sum);
                if (again != null)
                {
                    relationOrderChecked.add(label);
                    Anchor moved = relations.anchors.get(label);
                    if (moved != null) return moved;
                }
            }
        }
        if (!anchor.recovered && !anchor.anyFlow && (anchor.kind == Levels.RoundKind.ACCEPT || anchor.kind == Levels.RoundKind.COMMIT) && reached(anchor, "x") == null && never(anchor, null))
        {
            for (SFlow f : flows)
            {
                if (f.genes.type != Schedule.FlowType.REC || f.genes.op != anchor.op || f.crashed) continue;
                Anchor follow = new Anchor(anchor.op, anchor.kind, anchor.side, anchor.level, anchor.all).recovered(true);
                relations.anchors.put(label, follow);
                counts.merge("relation anchor R follows the partner's recovery", 1, Integer::sum);
                return follow;
            }
        }
        return anchor;
    }

    /** (R57, D.3) @return R's start node under a relation gene: keyed among the reachable replicas X's PreAccept has reached, or null (as drawn) */
    @Override
    @Nullable Id relationStart(SFlow flow)
    {
        if (relations == null || schedule.relVersion < 2 || flow.genes.type != Schedule.FlowType.REC) return null;
        Relations.Request r = relations.anchoring(flow.genes.label());
        if (r == null) return null;
        String xl = "T" + r.x;
        java.util.TreeSet<Id> known = new java.util.TreeSet<>();
        for (Shard shard : context.shards(r.x))
            for (Id id : shard.nodes)
                if (!isolated.containsKey(id) && roles.voted(xl, id)) known.add(id);
        counts.merge("relation start " + (known.isEmpty() ? "none where X is known (as drawn)" : "where X is known"), 1, Integer::sum);
        if (known.isEmpty()) return null;
        List<Id> list = new ArrayList<>(known);
        return list.get(Math.min(list.size() - 1, (int) (unit(mixKey(schedule.levelsSeed ^ mixKey(("relation start:" + flow.genes.label()).hashCode()))) * list.size())));
    }

    /** @return the run's relation genes as drawn (R-coverage.md C.6; empty while off) */
    public List<Relations.Request> relationRequests()
    {
        return Relations.on(schedule) ? Collections.unmodifiableList(relations().requests) : List.of();
    }
    /** the ops whose client submission has been delivered (under anchors) */
    final Set<Integer> submitted = new HashSet<>();
    /** whether the engine's last decision was a release of a pending message (to count anchors reached through one) */
    boolean lastReleased;

    private Decision released(boolean release, Decision decision)
    {
        lastReleased = release;
        return decision;
    }

    /** @return the flow's anchor: its explicit gene, else a keyed draw (a recovery on its own transaction; a coordinator after the first on an earlier one) */
    Anchor anchorOf(SFlow flow)
    {
        Anchor anchor = anchorOf.get(flow);
        if (anchor != null)
            return anchor;
        anchor = resolvedAnchor(flow, counts);
        anchorOf.put(flow, anchor);
        if (flow.genes.type == Schedule.FlowType.COORD && context.keys(flow.genes.op) != null)
            counts.merge("levels anchor coordinator X " + (Anchor.sharesKey(context.keys(flow.genes.op), context.keys(anchor.op)) ? "shares a key" : "shares no key"), 1, Integer::sum);
        counts.merge("levels anchor " + flow.genes.type + " " + (anchor.kind == null ? "END" : Anchor.KINDS[anchor.kind.ordinal()]) + ':' + anchor.side + ':' + anchor.level, 1, Integer::sum);
        return anchor;
    }

    /**
     * @return a flow's anchor: its explicit gene, else its keyed draw (a recovery on its own transaction; a coordinator
     *         after the first on an earlier one; a Waiting fetch at its drawn phase's round, see {@link #fetchAnchor})
     */
    static Anchor anchor(Schedule schedule, Schedule.FlowGenes genes)
    {
        return anchor(schedule, genes, true);
    }

    /** @param allowOther whether a recovery's draw may be on another transaction's recovery rounds (else its own draw, as when that is void) */
    static Anchor anchor(Schedule schedule, Schedule.FlowGenes genes, boolean allowOther)
    {
        String label = genes.label();
        String explicit = schedule.anchorGenes.get(label);
        if (explicit != null)
        {
            Anchor parsed = Anchor.parse(explicit);
            // (an explicit anchor on another transaction's recovery that is void falls to the flow's own keyed draw)
            if (allowOther || !parsed.other)
                return parsed;
        }
        if (genes.type == Schedule.FlowType.WAITING)
            return fetchAnchor(schedule, genes);
        long u = mixKey(schedule.levelsSeed ^ mixKey(("anchor:" + label).hashCode()));
        boolean all = unit(mixKey(u + 1)) < schedule.anchorAllChance;
        int op = genes.op;
        AnchorPoint a;
        if (genes.type == Schedule.FlowType.COORD)
        {
            a = COORDINATOR_ANCHORS.at(pick(schedule.coordinatorAnchorWeights, unit(mixKey(u + 2))));
            return new Anchor(-1, a.kind, a.side, a.level, all, -1, unit(mixKey(u + 3)), unit(mixKey(u + 4)) < schedule.anchorUnrelatedChance);
        }
        else
        {
            if (allowOther && unit(mixKey(u + 5)) < schedule.anchorOtherChance)
            {
                // (on another transaction Y's recovery rounds: Y/AC+ delivered ONE or QUORUM-1, Y/CM+ delivered ONE)
                // (by otherAnchorWeights: uniform weights pick as the uniform draw they replaced did)
                AnchorPoint o = OTHER_ANCHORS.at(pick(schedule.otherAnchorWeights != null ? schedule.otherAnchorWeights : Schedule.OTHER_ANCHORS_LEGACY, unit(mixKey(u + 6))));
                Anchor other = new Anchor(-1, o.kind, o.side, o.level, all, -1, unit(mixKey(u + 7)), false).recovered(o.recovered);
                other.other = true;
                return other;
            }
            if (allowOther && schedule.anchorOtherCoordChance > 0 && unit(mixKey(u + 8)) < schedule.anchorOtherCoordChance)
            {
                // (on another transaction Y's coordinator rounds, sharing a key with X: X's recovery while Y is mid-flight)
                AnchorPoint o = OTHER_COORD_ANCHORS.at(pick(schedule.otherCoordAnchorWeights, unit(mixKey(u + 9))));
                Anchor other = new Anchor(-1, o.kind, o.side, o.level, all, -1, unit(mixKey(u + 10)), false);
                other.other = true;
                return other;
            }
            a = RECOVERY_ANCHORS.at(pick(schedule.recoveryAnchorWeights, unit(mixKey(u + 2))));
        }
        return new Anchor(op, a.kind, a.side, a.level, all);
    }

    /** the anchors on another transaction's coordinator rounds (the 2026-12-01 plan), in {@link Schedule.Options#otherCoordAnchorWeights}' order */
    static final AnchorSet OTHER_COORD_ANCHORS = new AnchorSet("other-coord",
        point(Levels.RoundKind.PRE_ACCEPT, 's', Levels.Level.NONE), point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.ONE),
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.QUORUM), point(Levels.RoundKind.PRE_ACCEPT, 'r', Levels.Level.QUORUM),
        point(Levels.RoundKind.ACCEPT, 'd', Levels.Level.ONE));
    /** the anchors on another transaction's recovery rounds (R-interleaving.md 15), in {@link Schedule.Options#otherAnchorWeights}' order */
    static final AnchorSet OTHER_ANCHORS = new AnchorSet("other",
        new AnchorPoint(Levels.RoundKind.ACCEPT, 'd', Levels.Level.ONE, true, false), new AnchorPoint(Levels.RoundKind.ACCEPT, 'd', Levels.Level.QUORUM_1, true, false),
        new AnchorPoint(Levels.RoundKind.COMMIT, 'd', Levels.Level.ONE, true, false));
    /** a planned Waiting fetch's anchors, by the phase {@link Schedule.Options#fetchPhaseWeights} draws */
    static final AnchorSet FETCH_ANCHORS = new AnchorSet("fetch",
        point(Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.QUORUM), point(Levels.RoundKind.COMMIT, 'd', Levels.Level.ONE),
        point(Levels.RoundKind.COMMIT, 'd', Levels.Level.QUORUM_1), new AnchorPoint(Levels.RoundKind.COMMIT, 'd', Levels.Level.ALL, false, true));

    /** @return the flow's anchor on a concrete transaction (keyed draws resolved by keys; a void other-transaction anchor replaced by its own draw) */
    private Anchor resolvedAnchor(SFlow flow, @Nullable Map<String, Integer> counts)
    {
        if (Relations.on(schedule) && !schedule.anchorGenes.containsKey(flow.genes.label()))
        {
            // (an anchor the relation gene set: on the partner's coordinator rounds, or for a coordinator on an earlier op's)
            Anchor set = relations().anchors.get(flow.genes.label());
            if (set != null)
            {
                if (counts != null) counts.merge("relation anchor set " + flow.genes.type, 1, Integer::sum);
                return set;
            }
        }
        Anchor drawn = anchor(schedule, flow.genes);
        if (drawn.other)
        {
            Anchor other = drawn.resolvedOther(context, schedule, flow.genes.op);
            if (counts != null) counts.merge("levels anchor recovery other " + (drawn.recovered ? "" : "coord ") + (other == null ? (drawn.recovered ? "void (no Y with a planned recovery)" : "void (no Y sharing a key)") : "drawn"), 1, Integer::sum);
            if (other != null) return other;
            return anchor(schedule, flow.genes, false).resolved(context, flow.genes.op, counts);
        }
        return drawn.resolved(context, flow.genes.op, counts);
    }

    private static final Levels.RoundKind[] KIND_ORDER = { Levels.RoundKind.PRE_ACCEPT, Levels.RoundKind.ACCEPT, Levels.RoundKind.COMMIT, Levels.RoundKind.APPLY };

    private List<Round> roundsOf(String label, Levels.RoundKind kind, boolean recovered)
    {
        List<Round> rounds = roundsOf(label, kind);
        if (recovered) rounds.removeIf(round -> round.ballot <= 0);
        return rounds;
    }

    /** @return the rounds of the label and kind, in the order sent (a copy, as callers filter it) */
    private List<Round> roundsOf(String label, Levels.RoundKind kind)
    {
        return new ArrayList<>(indexedRounds(label, kind));
    }

    /** @return the rounds of the label and kind, in the order sent ({@link Rounds#roundsOf}: not to be modified) */
    private List<Round> indexedRounds(String label, Levels.RoundKind kind)
    {
        return parts.roundsOf(label, kind);
    }

    /**
     * @return null if the anchor is not reached; else the count's name: reached, or reached after falling back along
     *         the kind order to the latest kind sent (the named kind was not sent, and a later one was: e.g. the Accept
     *         of a fast path)
     */
    @Nullable String reached(Anchor anchor, String what)
    {
        int x = anchor.op;
        if (context.txnId(x) == null)
            return null;
        if (anchor.kind == null)
            return context.isComplete(x) ? what + " reached" : null;
        String label = "T" + x;
        Levels.RoundKind kind = anchor.kind;
        List<Round> rounds = roundsOf(label, kind, anchor.recovered);
        boolean fallback = false;
        if (rounds.isEmpty())
        {
            Levels.RoundKind latest = null;
            for (int i = kind.ordinal() + 1 ; i < KIND_ORDER.length ; ++i)
                if (!roundsOf(label, KIND_ORDER[i], anchor.recovered).isEmpty()) latest = KIND_ORDER[i];
            if (latest == null)
                return null;
            kind = latest;
            rounds = roundsOf(label, kind, anchor.recovered);
            fallback = true;
        }
        if (anchor.anyFlow && kind == Levels.RoundKind.COMMIT)
            rounds.addAll(roundsOf(label, Levels.RoundKind.APPLY));
        if (!levelMet(x, kind, rounds, anchor.side, anchor.level, anchor.all, anchor.shard))
            return null;
        return what + (fallback ? " reached (kind fallback)" : " reached");
    }

    private boolean levelMet(int x, Levels.RoundKind kind, List<Round> rounds, char side, Levels.Level level, boolean all, int only)
    {
        if (side == 's' || level == Levels.Level.NONE)
            return true;
        List<Shard> shards = context.shards(x);
        accord.primitives.TxnId txnId = context.txnId(x);
        if (shards == null || shards.isEmpty() || txnId == null)
            return false;
        if (only >= shards.size())
            only = shards.size() - 1;
        for (int si = 0 ; si < shards.size() ; ++si)
        {
            if (only >= 0 && si != only) continue;
            Shard shard = shards.get(si);
            Levels.Params params = Levels.Params.of(shard, txnId.fastPath());
            int target, have = 0;
            if (side == 'r')
            {
                target = Levels.reply(Levels.Level.QUORUM, kind, params);
                for (Id id : shard.nodes)
                    for (Round round : rounds)
                        if (round.replyDelivered.containsKey(id) || id.equals(round.flow.node)) { ++have; break; }
            }
            else
            {
                Levels.Level effective = level;
                target = Levels.reach(effective, kind, params);
                while (target == Levels.VOID && Levels.REACH.index(effective) > 1)
                {
                    effective = Levels.REACH.at(Levels.REACH.index(effective) - 1);
                    target = Levels.reach(effective, kind, params);
                }
                if (target == Levels.VOID) target = 1;
                boolean electors = Levels.electorsOnly(effective);
                for (Id id : shard.nodes)
                {
                    if (electors && !shard.isInFastPath(id)) continue;
                    for (Round round : rounds)
                        if (Roles.witness(round, id)) { ++have; break; }
                }
            }
            boolean met = have >= target;
            if (only >= 0) return met;
            if (all && !met) return false;
            if (!all && met) return true;
        }
        return all;
    }

    /**
     * @return the count's name if the recovery may start now, else null: under anchors, once its anchor is reached (a
     *         suspect recovery anchored on X's PreAccept at the suspect level instead, R-interleaving.md 4.5); without,
     *         a suspect recovery at the suspect level (step 5b), the others at step 5
     */
    private @Nullable String recoveryReady(SFlow flow)
    {
        int op = flow.genes.op;
        boolean suspect = isSuspect(flow);
        Anchor anchor = anchorOf(flow);
        if (suspect && anchor.kind == Levels.RoundKind.PRE_ACCEPT)
        {
            if (suspectLevelReached(op)) return "levels suspect start at level";
            return never(new Anchor(op, Levels.RoundKind.PRE_ACCEPT, 'd', Levels.Level.SUSPECT_FAST, true), null) ? "levels anchor fallback early recovery" : null;
        }
        if (relations != null && schedule.relVersion >= 2 && relations.anchors.get(flow.genes.label()) == anchor)
        {
            Anchor again = relationAnchorUpdate(flow, anchor);
            if (again != anchor) { anchorOf.put(flow, again); return null; }
        }
        String hit = reached(anchor, "levels anchor recovery");
        if (hit == null && never(anchor, null)) return "levels anchor fallback early recovery";
        return hit;
    }

    // (the recovery Y heads: Roles.Y_HEADS, R-simplify.md P5)

    /**
     * @return for a recovery's BEGIN round of X, its cut's head role on another transaction Y's state (R-interleaving.md
     *         15, addition 2; Y any other transaction sharing a key with X) and its predicate, or null for ANY: keyed by
     *         the round, drawn among the roles some recipient (or the sender) has, the absent ones' weights renormalised
     *         away (counted void-absent when the draw over all weights named one)
     */
    private @Nullable Object[] recoveryYHead(Round round, String key, List<InFlight> requests)
    {
        float[] w = schedule.recoveryYHeadWeights;
        if (w == null || w.length < 2 || w[0] + w[1] <= 0 || round.roundKind != Levels.RoundKind.RECOVER)
            return null;
        String xl = Roles.labelOf(round);
        int x = xl == null ? -1 : opOf(xl);
        if (x < 0 || !xl.equals("T" + x))
            return null;
        int[] own = context.keys(x);
        List<String> ys = new ArrayList<>();
        for (int y = 0 ; y < context.txnCount() ; ++y)
            if (y != x && context.txnId(y) != null && (own == null || Anchor.sharesKey(own, context.keys(y)))) ys.add("T" + y);
        List<java.util.function.Predicate<Id>> preds = List.of(
            id -> roles.voted(xl, id) && !roles.decided(xl, id) && ys.stream().anyMatch(y -> roles.acceptedRecovered(y, id)),
            id -> !roles.decided(xl, id) && ys.stream().anyMatch(y -> roles.decided(y, id)));
        Set<Id> candidates = new HashSet<>();
        for (InFlight m : requests) candidates.add(m.dst());
        if (round.flow.node != null) candidates.add(round.flow.node);
        float[] full = { Math.max(0, 1 - w[0] - w[1]), w[0], w[1] };
        float[] present = full.clone();
        for (int i = 0 ; i < 2 ; ++i)
        {
            boolean any = false;
            for (Id id : candidates) if (preds.get(i).test(id)) { any = true; break; }
            if (!any) present[i + 1] = 0;
        }
        double u = unit(mixKey(schedule.levelsSeed ^ mixKey(("yhead:" + key).hashCode())));
        int drawn = pick(full, u), actual = pick(present, u);
        if (drawn > 0 && present[drawn] == 0) counts.merge("levels recovery Y head " + Roles.Y_HEADS.label(drawn - 1) + " void-absent", 1, Integer::sum);
        if (actual == 0)
            return null;
        counts.merge("levels recovery Y head " + Roles.Y_HEADS.label(actual - 1) + " drawn", 1, Integer::sum);
        return new Object[] { Roles.Y_HEADS.label(actual - 1), preds.get(actual - 1) };
    }

    /** @return (for diagnosis) why an anchor was not reached by quiescence: X's state and the anchor's kind and side */
    private String whyUnreached(Anchor anchor, String flow)
    {
        int x = anchor.op;
        SFlow coordinator = x >= 0 && x < coordinators.length ? coordinators[x] : null;
        String state = context.txnId(x) == null ? "unissued" : coordinator != null && coordinator.crashed ? "crashed" : context.isComplete(x) ? "complete" : "running";
 String sent = anchor.kind == null ? "END" : !roundsOf("T" + x, anchor.kind, anchor.recovered).isEmpty() ? "sent" : "unsent";
        return flow + " " + (anchor.kind == null ? "END" : Anchor.KINDS[anchor.kind.ordinal()] + (anchor.recovered ? "+" : "")) + ":" + anchor.side + ":" + anchor.level + " X " + state + " " + sent;
    }

    /** the messages in flight at the current decision (for {@link #never}) */
    private List<InFlight> inFlightNow = List.of();

    /**
     * @return true if the anchor can no longer be reached, known before quiescence (R-interleaving.md 14.2, 14.4 rule
     *         F): X's coordinator has crashed or X is complete, and no message of X's rounds of the anchor's kind or a
     *         later one (any of X's requests to {@code to}, if given) is in flight on the anchor's side; then the flow
     *         falls back at once rather than at quiescence (after the pending set has drained)
     */
    private boolean never(Anchor anchor, @Nullable Id to)
    {
        if (to == null && (anchor.side == 's' || anchor.kind == null || anchor.level == Levels.Level.NONE))
            return false;
        int x = anchor.op;
        SFlow coordinator = x >= 0 && x < coordinators.length ? coordinators[x] : null;
        boolean ended;
        if (to == null && anchor.recovered)
        {
            // (on X's recovery rounds: X is complete, or every planned recovery of X has crashed)
            boolean live = false;
            for (SFlow flow : flows)
                if (flow.genes.type == Schedule.FlowType.REC && flow.genes.op == x && !flow.crashed) live = true;
            ended = context.isComplete(x) || !live;
        }
        else ended = anchor.anyFlow ? context.isComplete(x) : (coordinator != null && coordinator.crashed) || context.isComplete(x);
        if (!ended)
            return false;
        String label = "T" + x;
        boolean replies = to == null && anchor.side == 'r';
        for (InFlight m : inFlightNow)
        {
            if (m.isFromClient() || m.isReply() != replies) continue;
            Round round = parts.round(m);
            if (round == null || !label.equals(Roles.labelOf(round))) continue;
            if (to != null) { if (m.dst().equals(to)) return false; continue; }
            Levels.RoundKind kind = round.roundKind;
            if (kind.ordinal() >= anchor.kind.ordinal() && kind.ordinal() <= Levels.RoundKind.APPLY.ordinal() && (!anchor.recovered || round.ballot > 0)) return false;
        }
        return true;
    }

    /**
     * @return true if the client submission is held: under anchors, a coordinator after the first waits for its anchor
     *         on an earlier transaction, and, if its node replicates that transaction, until its node has seen one of
     *         that transaction's rounds (answer 14: so that its clock is likely ahead of it); else marks it submitted
     */
    private boolean heldSubmission(InFlight message)
    {
        int op = (int) message.packet.requestId;
        if (op < 0 || op >= coordinators.length || coordinators[op] == null || submitted.contains(op))
            return false;
        if (op == 0) { submitted.add(op); return false; }
        Anchor anchor = anchorOf(coordinators[op]);
        String hit = reached(anchor, "levels anchor coordinator");
        if (hit == null && never(anchor, null))
            hit = "levels anchor fallback early coordinator";
        if (hit == null)
        {
            heldOnce.add(op);
            return true;
        }
        submitted.add(op);
        recordRelease(op);
        counts.merge(hit, 1, Integer::sum);
        if (lastReleased) counts.merge("levels anchor reached through a release", 1, Integer::sum);
        return false;
    }

    // ---- witnessing and timestamps (R-interleaving.md 16; the user's decisions 2026-11-27) ----

    @Nullable DirectedSimulation simulation;
    long decisionIndex;
    /** the cut level each round was opened with (measurement) */
    final Map<Round, String> cutLevelOf = new IdentityHashMap<>();
    /** coordinators whose submission was held at least once; and, per released coordinator whose PreAccept event has yet to open: the decision index, and X's PreAccept state, at its release */
    final Set<Integer> heldOnce = new HashSet<>();
    final Map<Integer, Object[]> releasedY = new HashMap<>();

    /** @return the op whose coordinator's original PreAccept this round is, or -1 */
    private int coordinatorPreAcceptOp(Round round)
    {
        if (!"PRE_ACCEPT".equals(round.kind) || round.flow.kind != Flow.Kind.COORD || round.ballot != 0 || round.txn != null) return -1;
        String label = Roles.labelOf(round);
        int y = label == null ? -1 : opOf(label);
        return y >= 0 && label.equals("T" + y) ? y : -1;
    }

    /** @return x's coordinator's original PreAccept round, or null if not sent */
    private @Nullable Round coordinatorPreAccept(int x)
    {
        Round found = null;
        for (Round r : parts.rounds)
            if (coordinatorPreAcceptOp(r) == x) { found = r; break; }
        return found;
    }

    /** @return x's PreAccept state: unsent; pending (to {@code cut} if given, else anywhere); or finished (X at its PreAccept, or moved on) */
    private String preAcceptState(int x, @Nullable Set<Id> cut)
    {
        Round xr = coordinatorPreAccept(x);
        if (xr == null) return "X unsent";
        boolean any = false, inCut = false;
        if (inFlightNow != null)
            for (InFlight m : inFlightNow)
                if (!m.isFromClient() && !m.isReply() && parts.round(m) == xr) { any = true; inCut |= cut != null && cut.contains(m.dst()); }
        if (inCut) return "X pending to Y's cut";
        if (any) return cut == null ? "X pending" : "X pending elsewhere only";
        return parts.latestOf(xr.flow) != xr ? "X finished (moved on)" : "X finished (at PreAccept)";
    }

    private void recordRelease(int y)
    {
        if (y <= 0 || coordinators[y] == null) return;
        int x = anchorOf(coordinators[y]).op;
        releasedY.put(y, new Object[] { decisionIndex, x < 0 ? "X none" : preAcceptState(x, null), heldOnce.contains(y), -1L, "unsent", 0 });
    }

    static String anchorName(Anchor a)
    {
        if (a.kind == null) return "end";
        if (a.kind == Levels.RoundKind.PRE_ACCEPT) return a.side == 's' ? "sent" : String.valueOf(a.level);
        return Anchor.KINDS[a.kind.ordinal()] + ":" + a.level;
    }

    /** measurement: at Y's PreAccept event, the state of its anchor transaction X's PreAccept, by Y's anchor and X's cut level; and since Y's release */
    private void overlapStats(int y, Set<Id> cut)
    {
        if (coordinators[y] == null) return;
        Anchor anchor = anchorOf(coordinators[y]);
        int x = anchor.op;
        if (x < 0 || x == y) return;
        Round xr = coordinatorPreAccept(x);
        String state = preAcceptState(x, cut);
        String xCut = xr == null ? "-" : cutLevelOf.getOrDefault(xr, "?");
        String a = anchorName(anchor);
        counts.merge("levels overlap at Y's event: " + state, 1, Integer::sum);
        counts.merge("levels overlap at Y's event, Y anchor " + a + ": " + state, 1, Integer::sum);
        counts.merge("levels overlap at Y's event, Y anchor " + a + ", X cut " + xCut + ": " + state, 1, Integer::sum);
        Object[] rel = releasedY.remove(y);
        if (rel != null)
        {
            long between = decisionIndex - (Long) rel[0];
            String b = between <= 1 ? "0-1" : between <= 4 ? "2-4" : between <= 16 ? "5-16" : "17+";
            counts.merge("levels overlap release -> event (" + ((Boolean) rel[2] ? "held" : "not held") + "): " + rel[1] + " -> " + state, 1, Integer::sum);
            counts.merge("levels overlap decisions release -> event " + b + ": " + state, 1, Integer::sum);
            long sent = (Long) rel[3];
            if (sent >= 0)
            {
                long a1 = sent - (Long) rel[0], a2 = decisionIndex - sent;
                int queued = (Integer) rel[5];
                counts.merge("levels overlap decisions release -> Y's PA sent " + (a1 <= 1 ? "0-1" : a1 <= 4 ? "2-4" : a1 <= 16 ? "5-16" : "17+"), 1, Integer::sum);
                counts.merge("levels overlap decisions Y's PA sent -> event " + (a2 <= 1 ? "0-1" : a2 <= 4 ? "2-4" : a2 <= 16 ? "5-16" : "17+"), 1, Integer::sum);
                counts.merge("levels overlap events queued ahead of Y's PA " + (queued == 0 ? "0" : queued <= 2 ? "1-2" : "3+"), 1, Integer::sum);
                counts.merge("levels overlap at Y's PA sent: " + rel[4] + " -> at event: " + state, 1, Integer::sum);
            }
        }
        // (every earlier transaction sharing a key with Y, as R's 16.1 measure)
        int[] keys = context.keys(y);
        for (int z = 0 ; z < y ; ++z)
            if (keys == null || Anchor.sharesKey(keys, context.keys(z)))
                counts.merge("levels overlap at Y's event, any earlier X sharing a key: " + preAcceptState(z, cut), 1, Integer::sum);
    }

    /** measurement (the order-diversity gap): the event each windowed action came from; and, per earlier key-sharing X's PreAccept request pending at Y's PreAccept sent to one of Y's recipients, {y, x, anchor?, Y's round, Y's event opened?, events ahead} */
    final Map<InFlight, Round> windowFrom = new IdentityHashMap<>();
    final Map<Round, String> paLast = new IdentityHashMap<>();
    final Map<InFlight, List<Object[]>> gapTracked = new IdentityHashMap<>();

    /** @return an event's round classified against X and Y: flow kind, recovery, round kind, whose */
    private String gapClass(@Nullable Round r, int x, int y)
    {
        if (r == null) return "no event";
        String label = Roles.labelOf(r);
        int op = label == null ? -1 : opOf(label);
        int[] ky = context.keys(y);
        String rel = op < 0 ? "no txn" : op == x ? "X" : op == y ? "Y" : ky == null ? "other" : op < context.txnCount() && Anchor.sharesKey(ky, context.keys(op)) ? "key-sharing" : "unrelated";
        return r.flow.kind + (r.ballot != 0 ? " rec" : "") + " " + r.roundKind + " of " + rel;
    }

    /** measurement: at Y's PreAccept sent, the events queued ahead of it, and X's pending PreAccept requests to Y's recipients */
    private void gapAtSent(int y, Round yRound, List<InFlight> messages)
    {
        int anchor = coordinators[y] != null ? anchorOf(coordinators[y]).op : -1;
        int ahead = 0;
        for (Event e : queue)
        {
            if (e.round == yRound) break;
            ++ahead;
            counts.merge("levels gap queued ahead of Y's PA: " + gapClass(e.round, anchor, y), 1, Integer::sum);
        }
        Set<Id> recipients = new HashSet<>();
        for (InFlight m : messages)
            if (!m.isFromClient() && !m.isReply() && parts.round(m) == yRound) recipients.add(m.dst());
        int[] ky = context.keys(y);
        for (int x = 0 ; x < y ; ++x)
        {
            if (ky != null && !Anchor.sharesKey(ky, context.keys(x))) continue;
            Round xr = coordinatorPreAccept(x);
            if (xr == null) continue;
            String who = x == anchor ? "anchor" : "other";
            boolean pending = false;
            for (InFlight m : messages) pending |= !m.isFromClient() && !m.isReply() && parts.round(m) == xr;
            if (!pending)
            {
                String last = paLast.getOrDefault(xr, "none (local only)");
                counts.merge("levels gap X " + who + " finished at Y's PA sent, last request by " + last, 1, Integer::sum);
                counts.merge("levels gap X " + who + " finished at Y's PA sent, last request at " + last.replaceAll("^.* at ", ""), 1, Integer::sum);
            }
            counts.merge("levels gap X " + who + " at Y's PA sent: " + (pending ? "pending" : "finished") + (who.equals("anchor") ? ", Y anchor " + anchorName(anchorOf(coordinators[y])) : ""), 1, Integer::sum);
            int n = 0;
            for (InFlight m : messages)
            {
                if (m.isFromClient() || m.isReply() || parts.round(m) != xr || !recipients.contains(m.dst())) continue;
                gapTracked.computeIfAbsent(m, ignore -> new ArrayList<>()).add(new Object[] { y, x, who, yRound, Boolean.FALSE, (long) ahead });
                ++n;
            }
            if (n > 0) counts.merge("levels gap X " + who + " remainder to Y's recipients at Y's PA sent", n, Integer::sum);
            if (n > 0) counts.merge("levels gap X " + who + " pairs with a remainder at Y's PA sent, queued ahead " + (ahead == 0 ? "0" : ahead <= 2 ? "1-2" : "3+"), 1, Integer::sum);
        }
    }

    /** measurement: at Y's PreAccept event, the tracked remainders still pending, in or outside Y's cut */
    private void gapAtEvent(int y, Set<Id> cut)
    {
        for (Map.Entry<InFlight, List<Object[]>> e : gapTracked.entrySet())
            for (Object[] t : e.getValue())
                if ((Integer) t[0] == y && !(Boolean) t[4])
                {
                    t[4] = Boolean.TRUE;
                    boolean live = inFlightSet.contains(e.getKey());
                    counts.merge("levels gap X " + t[2] + " remainder at Y's event: " + (!live ? "gone" : cut.contains(e.getKey().dst()) ? "kept, in Y's cut" : "kept, outside Y's cut"), 1, Integer::sum);
                }
    }

    private void gapDecided(InFlight m, Decision decision)
    {
        Round from = windowFrom.remove(m);
        List<Object[]> ts = gapTracked.remove(m);
        if (ts == null) return;
        for (Object[] t : ts)
        {
            int y = (Integer) t[0], x = (Integer) t[1];
            Round yRound = (Round) t[3];
            boolean opened = (Boolean) t[4];
            boolean yFirst = yRound.delivered.containsKey(m.dst());
            String outcome = decision.verb != DELIVER ? "not delivered" : yFirst ? "Y first" : opened ? "X first, at or after Y's event" : "X first, before Y's event";
            counts.merge("levels gap X " + t[2] + " outcome: " + outcome, 1, Integer::sum);
            if (!opened)
            {
                String cat = decision.category.replaceAll(" (before|with)$", "");
                String at = gapClass(from, x, y);
                counts.merge("levels gap X " + t[2] + " before Y's event by " + cat + " at " + at, 1, Integer::sum);
                counts.merge("levels gap X " + t[2] + " before Y's event by " + cat, 1, Integer::sum);
                counts.merge("levels gap X " + t[2] + " before Y's event at " + at, 1, Integer::sum);
            }
            else if (!yFirst && decision.verb == DELIVER)
                counts.merge("levels gap X " + t[2] + " X first at or after Y's event by " + decision.category + (from == yRound ? " at Y's event" : " at " + gapClass(from, x, y)), 1, Integer::sum);
        }
    }

    /** measurement: deliveries of an anchor transaction X's PreAccept requests and replies after Y's release, before Y's PreAccept event, by category */
    @Override
    Decision count(Decision decision)
    {
        if (decision.choice instanceof InFlight)
        {
            InFlight m = (InFlight) decision.choice;
            Round r = m.isFromClient() || m.isReply() ? null : parts.round(m);
            int x = r == null ? -1 : coordinatorPreAcceptOp(r);
            if (x >= 0)
            {
                // (measurement: the rule and event that decided a coordinator's PreAccept request last)
                Round from = windowFrom.get(m);
                String at = from == null ? "no event" : from == r ? "X's own event" : gapClass(from, x, x).replace(" of X", " of X (later)");
                paLast.put(r, decision.category.replaceAll(" (before|with)$", "") + " at " + at);
            }
            if (!gapTracked.isEmpty()) gapDecided(m, decision);
            else windowFrom.remove(m);
        }
        if (decision.choice instanceof InFlight && decision.verb == DELIVER)
        {
            // (measurement: how coordinators' original PreAccept requests and replies are delivered, by category)
            InFlight m = (InFlight) decision.choice;
            Round r = m.isFromClient() ? null : parts.round(m);
            if (r != null && coordinatorPreAcceptOp(r) >= 0 && !m.src().equals(m.dst()))
                counts.merge("levels PA " + (m.isReply() ? "reply" : "request") + " delivered by " + decision.category, 1, Integer::sum);
        }
        if (!releasedY.isEmpty() && decision.choice instanceof InFlight)
        {
            InFlight m = (InFlight) decision.choice;
            Round r = m.isFromClient() ? null : parts.round(m);
            int x = r == null ? -1 : coordinatorPreAcceptOp(r);
            if (x >= 0)
                for (int y : releasedY.keySet())
                    if (coordinators[y] != null && anchorOf(coordinators[y]).op == x)
                    {
                        counts.merge("levels overlap X PA " + (m.isReply() ? "reply" : "request") + " after Y's release by " + decision.category, 1, Integer::sum);
                        break;
                    }
        }
        return super.count(decision);
    }

    /** inject a conflict timestamp into the node's MaxConflicts for op's keys (as {@code Scenario.injectVotes}) */
    /** (measurement) the MaxConflicts this engine injected: node, timestamp and the call it was injected at (see {@link #inject}) */
    public final List<Object[]> injections = new ArrayList<>();

    private void inject(Id node, int op, accord.primitives.Timestamp conflict)
    {
        if (simulation != null) injections.add(new Object[] { node, conflict, simulation.calls() });
        accord.primitives.Txn txn = context.txn(op);
        accord.primitives.TxnId txnId = context.txnId(op);
        if (simulation == null || txn == null || txnId == null) return;
        accord.local.Node n = simulation.nodes().get(node);
        if (n == null) return;
        accord.primitives.Participants<?> participants = txn.keys().toParticipants();
        for (accord.impl.basic.DelayedCommandStores.DelayedCommandStore store : accord.test.impl.directed.LocalCommands.stores(n))
            store.unsafeInjectMaxConflict(participants, txnId.epoch(), conflict, accord.primitives.Timestamp.NONE);
    }

    /**
     * the pair timestamp genes (the user's decision 1): at Y's PreAccept event, for each other issued transaction X
     * sharing a key, with {@link Schedule#pairTimestampChance} (keyed per pair), at each of Y's recipients that
     * replicates X, a keyed draw: HIGHER (Y's proposal there above X's TxnId: X's TxnId into its MaxConflicts), LOWER
     * (X's proposal there above Y's, if X has yet to reach it: Y's TxnId), or NATURAL
     */
    private void pairTimestamps(int y, List<InFlight> requests)
    {
        accord.primitives.TxnId ty = context.txnId(y);
        int[] keys = context.keys(y);
        if (ty == null) return;
        for (int x = 0 ; x < context.txnCount() ; ++x)
        {
            accord.primitives.TxnId tx = context.txnId(x);
            if (x == y || tx == null || (keys != null && !Anchor.sharesKey(keys, context.keys(x)))) continue;
            long pairKey = mixKey(schedule.levelsSeed ^ mixKey(("timestamps:" + x + ":" + y).hashCode()));
            if (unit(pairKey) >= schedule.pairTimestampChance) continue;
            List<Shard> shardsX = context.shards(x);
            String xl = "T" + x;
            for (InFlight m : requests)
            {
                Id v = m.dst();
                boolean replica = false;
                if (shardsX != null) for (Shard shard : shardsX) replica |= shard.contains(v);
                if (!replica) continue;
                int pick = pick(schedule.pairTimestampWeights, unit(mixKey(pairKey ^ (v.id * 0x9E3779B97F4A7C15L))));
                if (pick == 0)
                {
                    inject(v, y, tx);
                    counts.merge("levels timestamps HIGHER " + (ty.compareTo(tx) < 0 ? "enacted" : "natural already"), 1, Integer::sum);
                }
                else if (pick == 1)
                {
                    inject(v, y, ty);
                    counts.merge("levels timestamps LOWER " + (ty.compareTo(tx) > 0 && !roles.voted(xl, v) ? "enacted" : roles.voted(xl, v) ? "no-op (X there)" : "natural already"), 1, Integer::sum);
                }
                else counts.merge("levels timestamps NATURAL", 1, Integer::sum);
            }
        }
    }


    /**
     * @return the cut's rank head for a transaction's PreAccept under anchors: if a FALSE_SUSPECT
     *         recovery of an earlier conflicting transaction X is planned and this transaction is anchored on X, the
     *         electors X's PreAccept has not reached but is pending to (so that this one reaches them first: the hidden
     *         dissent, 4.5), X's rounds then getting no composition ({@code skip})
     */
    private @Nullable java.util.function.Predicate<Id> anchorHeads(Round round, Set<String> skip)
    {
        if (round.roundKind != Levels.RoundKind.PRE_ACCEPT)
            return null;
        String label = Roles.labelOf(round);
        int y = label == null ? -1 : opOf(label);
        if (y < 0 || !label.equals("T" + y))
            return null;
        Set<Id> dissenters = new HashSet<>();
        if (y > 0 && coordinators[y] != null && round.flow.kind == Flow.Kind.COORD)
        {
            int x = anchorOf(coordinators[y]).op;
            accord.primitives.TxnId tx = context.txnId(x), ty = context.txnId(y);
            List<Shard> shards = context.shards(x);
            if (tx != null && ty != null && (ty.kind().witnesses(tx) || tx.kind().witnesses(ty)) && shards != null && falseSuspectPlanned(x, shards, tx))
            {
                String xl = "T" + x;
                Set<Id> pendingX = new HashSet<>();
                for (InFlight m : pendingSet.keySet())
                {
                    Round p = m.isReply() ? null : parts.round(m);
                    if (p != null && xl.equals(Roles.labelOf(p)) && p.roundKind == Levels.RoundKind.PRE_ACCEPT) pendingX.add(m.dst());
                }
                for (Shard shard : shards)
                    for (Id id : shard.nodes)
                        if (shard.isInFastPath(id) && pendingX.contains(id) && !roles.voted(xl, id)) dissenters.add(id);
                skip.add(xl);
                {
                    // (the user's decision 1: the dissent electors see a timestamp above X's directly, by MaxConflicts:
                    //  Y's TxnId if above X's, else just above X's, as Scenario.injectVotes' BUMP)
                    accord.primitives.Timestamp above = ty.compareTo(tx) > 0 ? ty : null;
                    for (Id d : dissenters)
                        inject(d, y, above != null ? above : accord.primitives.Timestamp.fromValues(tx.epoch(), tx.hlc() + 1, d));
                    counts.merge("levels suspect dissent injected" + (above != null ? " (Y above X)" : " (bump)"), dissenters.size(), Integer::sum);
                }
                counts.merge("levels suspect dissent arranged", 1, Integer::sum);
                counts.merge("levels suspect dissent candidates", dissenters.size(), Integer::sum);
            }
        }
        if (dissenters.isEmpty())
            return null;
        return dissenters::contains;
    }

    /** @return true if a suspect recovery of x yet to begin draws FALSE_SUSPECT in some shard */
    private boolean falseSuspectPlanned(int x, List<Shard> shards, accord.primitives.TxnId tx)
    {
        if (schedule.suspectChance <= 0 || x >= recoveries.size())
            return false;
        for (SFlow flow : recoveries.get(x))
        {
            if (!isSuspect(flow) || suspectBegun.contains(flow)) continue;
            for (int si = 0 ; si < shards.size() ; ++si)
                if (suspectVariant(flow, si, Levels.Params.of(shards.get(si), tx.fastPath())) == Levels.INFERENCE.index(Levels.Level.FALSE_SUSPECT))
                    return true;
        }
        return false;
    }

    private double suspectDraw(SFlow flow, int si)
    {
        return unit(mixKey(schedule.levelsSeed ^ mixKey(flow.genes.label().hashCode()) ^ ((long) si << 32) ^ 0x5B5L));
    }

    /** @return the suspect variant drawn for the flow's shard (voids renormalised away), or -1 if every variant is void */
    private int suspectVariant(SFlow flow, int si, Levels.Params params)
    {
        Levels.Level[] variants = Levels.INFERENCE.values();
        boolean[] present = new boolean[variants.length];
        for (Levels.Level v : variants) present[Levels.INFERENCE.index(v)] = Levels.suspectVotes(v, params, params.r) != Levels.VOID;
        String explicit = schedule.suspectGenes.get(flow.genes.label());
        if (explicit != null && !explicit.equals("on") && !explicit.equals("off") && present[Levels.INFERENCE.index(Levels.INFERENCE.parse(explicit))])
            return Levels.INFERENCE.index(Levels.INFERENCE.parse(explicit));
        return Roles.drawAmongPresent(schedule.suspectWeights, present, suspectDraw(flow, si));
    }

    // ---- crash points and node faults (step 6) ----

    /** the cut each round was opened with (for faults that isolate a round's recipient) */
    // (in event order, not identity order: resolveLevels binds rounds to slots as it meets them, which under
    //  the retired binding by kind depended on the order, so an identity-ordered map made such runs depend on identity hashes)
    final Map<Round, Set<Id>> cutOfRound = new java.util.LinkedHashMap<>();
    /** the heals scheduled: the event count at which each heals */
    final Map<Step, Long> healAt = new IdentityHashMap<>();
    final Map<Step, Anchor> faultAnchors = new IdentityHashMap<>();
    static final int HEAL_EVENTS = 16;

    /**
     * A flow's crash point on its rounds: it crashes as it sends the round of its slot {@code crashAfter} (or a later
     * one, if that slot is skipped). The round's requests go out and the crash comes once the flow has heard its drawn reply
     * level of the round ({@link #crashLevel}; NONE: at once), or as it sends any later round (dropped), or once
     * nothing of the round is in flight, whichever is first ({@link #crashArmedBefore}, {@link #fireArmedCrashes})
     */
    private void crashBefore(Round round)
    {
        SFlow flow = flowOf(round.flow);
        if (flow == null || flow.crashed || flow.genes.crashAfter < 0 || flow.crash == null || flow.crash.done || crashExempt(flow))
            return;
        int slot = slotOf(flow, round);
        if (slot < flow.genes.crashAfter)
            return;
        flow.crash.done = true;
        counts.merge("levels crash before slot " + flow.genes.crashAfter, 1, Integer::sum);
        Levels.Level level = crashLevel(flow, round);
        if (level == Levels.Level.NONE)
        {
            // (the round's requests were sent before the crash: its event opens as usual; its replies and later rounds are lost)
            counts.merge("levels crash slot " + slot + " NONE: at the send", 1, Integer::sum);
            failures.crash(flow, round.sentAt + 1);
            return;
        }
        armedCrashes.put(flow, new ArmedCrash(round, level, slot));
    }

    /** a crash after its round's send, waiting for its reply level ({@link #crashBefore}) */
    static final class ArmedCrash
    {
        final Round round;
        final Levels.Level level;
        final int slot;
        ArmedCrash(Round round, Levels.Level level, int slot) { this.round = round; this.level = level; this.slot = slot; }
    }

    /** the crashes armed, by flow, in the order armed */
    final Map<SFlow, ArmedCrash> armedCrashes = new LinkedHashMap<>();
    /** the crash reply levels drawn, by flow (for {@link #materialised}) */
    final Map<SFlow, Levels.Level> crashLevels = new LinkedHashMap<>();

    /** @return the flow's crash reply level for its crash round: explicit, else keyed by its label among the levels defined for the round's kind */
    private Levels.Level crashLevel(SFlow flow, Round round)
    {
        Levels.Level level;
        String explicit = schedule.crashReplyGenes.get(flow.genes.label());
        if (explicit != null) level = Levels.REPLY.parse(explicit);
        else
        {
            Levels.RoundKind kind = round.roundKind;
            Levels.Level[] levels = Levels.REPLY.values();
            float[] weights = schedule.crashReplyWeights != null ? schedule.crashReplyWeights : Schedule.CRASH_REPLIES;
            boolean[] present = new boolean[levels.length];
            for (Levels.Level l : levels)
                present[Levels.REPLY.index(l)] = Levels.REPLY.index(l) < weights.length
                                       && !(l == Levels.Level.QUORUM_1 && kind == Levels.RoundKind.AUX) && !(l == Levels.Level.FAST && kind != Levels.RoundKind.PRE_ACCEPT);
            double u = unit(mixKey(schedule.levelsSeed ^ mixKey(("crash:" + flow.genes.label()).hashCode()) ^ 0xC5A5L));
            int i = Roles.drawAmongPresent(weights, present, u);
            level = i < 0 ? Levels.Level.NONE : levels[i];
        }
        crashLevels.put(flow, level);
        return level;
    }

    /** @return true if a later round of a flow with an armed crash is being sent: the flow crashes before it, and it is dropped */
    private boolean crashArmedBefore(Round round)
    {
        SFlow flow = flowOf(round.flow);
        ArmedCrash armed = flow == null ? null : armedCrashes.get(flow);
        if (armed == null || armed.round == round)
            return false;
        armedCrashes.remove(flow);
        if (flow.crashed)
            return false;
        counts.merge("levels crash slot " + armed.slot + " " + armed.level + ": next round dropped, " + (levelMet(armed.round, Levels.Level.QUORUM) ? "after a quorum" : "below a quorum"), 1, Integer::sum);
        failures.crash(flow, round.sentAt);
        return true;
    }

    /** crash the flows with an armed crash whose reply level is met, or whose round has nothing left in flight */
    private void fireArmedCrashes(Choices choices)
    {
        java.util.Iterator<Map.Entry<SFlow, ArmedCrash>> it = armedCrashes.entrySet().iterator();
        while (it.hasNext())
        {
            Map.Entry<SFlow, ArmedCrash> e = it.next();
            SFlow flow = e.getKey();
            ArmedCrash armed = e.getValue();
            if (flow.crashed) { it.remove(); continue; }
            String why = null;
            if (levelMet(armed.round, armed.level)) why = "at the level";
            else
            {
                boolean inFlight = false;
                for (InFlight message : choices.messages)
                    if (!message.isFromClient() && parts.round(message) == armed.round) { inFlight = true; break; }
                if (!inFlight) why = "level unreachable";
            }
            if (why == null) continue;
            it.remove();
            counts.merge("levels crash slot " + armed.slot + " " + armed.level + ": " + why, 1, Integer::sum);
            failures.crash(flow, simulation.calls());
        }
    }

    /** the latest round event of each flow (for {@link #fireDeadCrashes}) */
    final Map<SFlow, Round> lastRoundOf = new LinkedHashMap<>();

    /**
     * A flow whose crash has not come (its slot not sent), that has sent a
     * round and has nothing of its rounds in flight, crashes now (after its last round, all of it heard or lost)
     */
    private boolean fireDeadCrashes(Choices choices)
    {
        boolean fired = false;
        Set<SFlow> busy = null;
        for (Map.Entry<SFlow, Round> e : lastRoundOf.entrySet())
        {
            SFlow flow = e.getKey();
            if (flow.crashed || flow.genes.crashAfter < 0 || flow.crash == null || flow.crash.done || crashExempt(flow)) continue;
            if (busy == null)
            {
                busy = Collections.newSetFromMap(new IdentityHashMap<>());
                for (InFlight message : choices.messages)
                {
                    if (message.isFromClient()) continue;
                    Round r = parts.round(message);
                    SFlow f = r == null ? null : flowOf(r.flow);
                    if (f != null) busy.add(f);
                }
            }
            if (busy.contains(flow)) continue;
            flow.crash.done = true;
            flow.crashDead = true;
            counts.merge("levels crash slot " + flow.genes.crashAfter + " dead: fired after slot " + slotOf(flow, e.getValue()) + " " + e.getValue().kind, 1, Integer::sum);
            {
                // measurement (R36 (2)): was the flow still awaiting replies of its last round (lost ones: it waits for timeouts)?
                int awaited = 0;
                for (accord.test.impl.directed.DirectedNetwork.AwaitingReply a : choices.awaitingReplies)
                    if (parts.round(a) == e.getValue()) ++awaited;
                counts.merge("levels crash dead after " + e.getValue().kind + ": " + (awaited == 0 ? "nothing awaited" : "awaiting " + (awaited == 1 ? "1 reply" : "2+ replies")), 1, Integer::sum);
            }
            failures.crash(flow, simulation.calls());
            fired = true;
        }
        return fired;
    }

    /** @return whether the round's flow has heard the reply level of the round in every shard it was sent to (its own reply, local, counted; ONE as one other, R 14.5.1) */
    private boolean levelMet(Round round, Levels.Level level)
    {
        if (level == Levels.Level.NONE)
            return true;
        Levels.RoundKind kind = round.roundKind;
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        if (shards == null || shards.isEmpty())
            return !round.replyDelivered.isEmpty();
        accord.primitives.TxnId txnId = context.txnId(op);
        for (Shard shard : shards)
        {
            boolean sent = false;
            for (Id id : round.sent.keySet()) if (shard.contains(id)) { sent = true; break; }
            if (!sent) continue;
            int target = replyTarget(level, kind, shard, txnId);
            int heard = round.flow.node != null && shard.contains(round.flow.node) && !round.replyDelivered.containsKey(round.flow.node) ? 1 : 0;
            if (heard == 1 && target == 1) target = 2;
            for (Id id : round.replyDelivered.keySet()) if (shard.contains(id)) ++heard;
            if (heard < target) return false;
        }
        return true;
    }

    /** @return a node fault's anchor: explicit ({@code F<i>}), else a recovery anchor on its transaction (keyed) */
    private Anchor faultAnchor(Step fault, int index)
    {
        Anchor anchor = faultAnchors.get(fault);
        if (anchor != null)
            return anchor;
        String explicit = schedule.anchorGenes.get("F" + index);
        if (explicit != null) anchor = Anchor.parse(explicit);
        else
        {
            long u = mixKey(schedule.levelsSeed ^ mixKey(("fault:" + index).hashCode()));
            Schedule.FaultGenes genes = fault.fault;
            boolean byTxn = genes.target == Roles.Role.X_COORD || genes.target == Roles.Role.RECOVERER || genes.target == Roles.Role.RECIPIENT;
            int op = byTxn ? genes.index : (int) (unit(mixKey(u + 3)) * context.txnCount());
            float[] weights = schedule.faultAnchorWeights != null ? schedule.faultAnchorWeights
                            : schedule.recoveryAnchorWeights != null ? schedule.recoveryAnchorWeights : new Schedule.Options().recoveryAnchorWeights;
            AnchorPoint a = RECOVERY_ANCHORS.at(pick(weights, unit(mixKey(u + 2))));
            anchor = new Anchor(op, a.kind, a.side, a.level, unit(mixKey(u + 1)) < schedule.anchorAllChance);
        }
        faultAnchors.put(fault, anchor);
        return anchor;
    }

    /**
     * Node faults isolate their node once their anchor is reached and the node resolves (within the failure budget, else
     * rejected, counted); a heal (a fault's, or a crashed node's) is scheduled 1 + its fraction x {@link #HEAL_EVENTS}
     * round events after its fault, and heals then, or at quiescence
     * @return true if, at quiescence, a node was healed
     */
    private boolean faultsAndHeals(DirectedSimulation simulation, boolean quiescent)
    {
        int index = 0;
        for (Step part : faults)
        {
            if (part.kind == StepKind.NODE_FAULT && part.fault != null)
            {
                int i = index++;
                if (part.done || quiescent) continue;
                Anchor anchor = faultAnchor(part, i);
                if (reached(anchor, "") == null) continue;
                Id node = resolveLevels(part.fault);
                if (node == null) continue;
                part.done = true;
                if (isolated.containsKey(node) || !failures.isWithinBudget(node))
                {
                    counts.merge("levels fault rejected", 1, Integer::sum);
                    if (part.heal != null) part.heal.done = true;
                    continue;
                }
                part.node = node;
                isolated.put(node, simulation.calls());
                if (localEvents != null) localEvents.accept(node, "ISOLATED");
                counts.merge("levels isolate " + Roles.FAULT_TARGETS.label(part.fault.target), 1, Integer::sum);
            }
        }
        for (Step heal : faults)
        {
            if (heal.kind != StepKind.NODE_HEAL || heal.done || heal.ofFault == null || !heal.ofFault.done || heal.ofFault.node == null) continue;
            Long at = healAt.get(heal);
            if (at == null)
            {
                double u = Math.max(0, Math.min(1, heal.delay));
                healAt.put(heal, at = eventCount + 1 + (long) (u * HEAL_EVENTS));
            }
            if (!quiescent && eventCount < at) continue;
            heal.done = true;
            if (isolated.remove(heal.ofFault.node) != null)
            {
                counts.merge(quiescent ? "levels heal at quiescence" : "levels heal", 1, Integer::sum);
                if (localEvents != null) localEvents.accept(heal.ofFault.node, "HEALED");
                if (quiescent) return true;
            }
        }
        return false;
    }

    /** @return the fault's node: as the positions model resolves it, except a coordinator round's recipient, which is of its cut (or not, if late) */
    private @Nullable Id resolveLevels(Schedule.FaultGenes fault)
    {
        if (fault.target != Roles.Role.RECIPIENT)
            return failures.resolve(fault);
        SFlow coord = fault.index < coordinators.length ? coordinators[fault.index] : null;
        if (coord == null)
            return null;
        List<Id> reached = new ArrayList<>();
        for (Map.Entry<Round, Set<Id>> e : cutOfRound.entrySet())
        {
            Round round = e.getKey();
            if (flowOf(round.flow) != coord || slotOf(coord, round) != fault.slot) continue;
            for (Id id : round.delivered.keySet())
                if (e.getValue().contains(id) != fault.late && !reached.contains(id) && !id.equals(round.flow.node)) reached.add(id);
        }
        if (reached.isEmpty())
            return null;
        reached.sort(java.util.Comparator.naturalOrder());
        return reached.get(fault.recipient % reached.size());
    }

    /**
     * the planned Waiting fetches' anchors: a phase drawn (keyed) by {@link Schedule#fetchPhaseWeights} (or, for a
     * schedule without them, its fetch chances or their defaults), and the round of that phase: UNDECIDED X/PA delivered QUORUM; COMMIT_IN_FLIGHT X/CM delivered ONE;
     * STABLE_IN_FLIGHT X/CM delivered QUORUM-1; DISSEMINATED X/CM delivered ALL (every shard)
     */
    static Anchor fetchAnchor(Schedule schedule, Schedule.FlowGenes genes)
    {
        long u = mixKey(schedule.levelsSeed ^ mixKey(("anchor:" + genes.label()).hashCode()));
        float[] weights = schedule.fetchPhaseWeights != null ? schedule.fetchPhaseWeights
                        : schedule.fetchChances != null ? schedule.fetchChances : Schedule.FETCH_PHASE_LEGACY;
        AnchorPoint a = FETCH_ANCHORS.at(Math.min(FETCH_ANCHORS.size() - 1, pick(weights, unit(mixKey(u + 2)))));
        return new Anchor(genes.op, a.kind, a.side, a.level, a.all);
    }

    private @Nullable Decision fetchStart(Choices choices)
    {
        for (int op = 0 ; op < waiting.size() ; ++op)
        {
            SFlow flow = null;
            for (SFlow w : waiting.get(op)) if (!w.start.done) { flow = w; break; }
            if (flow == null) continue;
            String hit = reached(anchorOf(flow), "levels anchor fetch");
            if (hit == null) continue;
            accord.primitives.TxnId txnId = context.txnId(op);
            for (DirectedSimulation.ProgressLogChoice run : choices.progressLog)
            {
                if (run.runKind != accord.impl.progresslog.TxnStateKind.Waiting || !run.txnId.equals(txnId) || isolated.containsKey(run.node()) || !starts.isAt(flow, run.node())) continue;
                pendingStarts.put(run, flow);
                flow.start.done = true;
                counts.merge("fetch planned started", 1, Integer::sum);
                counts.merge(hit, 1, Integer::sum);
                return count(Decision.of(run, RUN, "levels anchor fetch start"));
            }
        }
        return null;
    }

    // ---- per shard (R-interleaving.md 4.7; step 7) ----

    final Set<String> perShardCounted = new HashSet<>();

    /** @return true if the round's shards after the first take their own genes: explicit, or with the run's per-shard chance (keyed) */
    private boolean perShard(String key, Schedule.RoundGenes genes)
    {
        if (schedule.roundGenes.get(key) == genes)
            return genes.shards != null;
        return schedule.levelsPerShardChance > 0 && unit(mixKey(mixKey(schedule.levelsSeed ^ mixKey(schedule.drawKey(key).hashCode())) + 10)) < schedule.levelsPerShardChance;
    }

    /** @return the genes of the round's shard {@code si}, or null if it takes the round's own (the first shard, or a round not per shard) */
    @Nullable Schedule.ShardGenes shardGenes(String key, Schedule.RoundGenes genes, Levels.RoundKind kind, int si)
    {
        if (si == 0 || !perShard(key, genes))
            return null;
        if (schedule.roundGenes.get(key) == genes)
            return si - 1 < genes.shards.size() ? genes.shards.get(si - 1) : null;
        long u = mixKey(mixKey(schedule.levelsSeed ^ mixKey(schedule.drawKey(key).hashCode())) ^ (si * 0x9E3779B97F4A7C15L));
        float[] weights = (kind == Levels.RoundKind.PRE_ACCEPT && schedule.preAcceptCutWeights != null ? schedule.preAcceptCutWeights : schedule.cutLevelWeights).clone();
        if (kind != Levels.RoundKind.PRE_ACCEPT) weights[Levels.CUT.index(Levels.Level.FAST)] = 0;
        Levels.Level cut = Levels.CUT.at(pick(weights, unit(mixKey(u + 1))));
        Schedule.Fate fate = Schedule.Fate.values()[pick(schedule.fateWeights, unit(mixKey(u + 3)))];
        Levels.Level reply = genes.reply;
        if (schedule.replies == Schedule.Replies.LEVELLED)
        {
            float[] replyWeights = schedule.replyLevelWeights.clone();
            if (kind != Levels.RoundKind.PRE_ACCEPT) replyWeights[Levels.REPLY.index(Levels.Level.FAST)] = 0;
            reply = Levels.REPLY.at(pick(replyWeights, unit(mixKey(u + 9))));
        }
        if (perShardCounted.add(key + '#' + si)) counts.merge("levels per shard", 1, Integer::sum);
        return new Schedule.ShardGenes(cut, (float) unit(mixKey(u + 2)), fate, reply);
    }

    /** @return the fate of a recipient outside the round's cut: its first shard's (in the transaction's shard order) */
    private Schedule.Fate fateOf(Round round, Schedule.RoundGenes genes, Id node)
    {
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        if (shards != null)
        {
            for (int si = 0 ; si < shards.size() ; ++si)
            {
                if (!shards.get(si).contains(node)) continue;
                Schedule.ShardGenes sg = shardGenes(keyOf(round), genes, round.roundKind, si);
                Schedule.Fate fate = sg == null ? genes.fate : sg.fate;
                return fate == Schedule.Fate.DELIVER ? fate : suspectDeliver(round, op, shards.get(si), node, fate);
            }
        }
        return genes.fate;
    }

    /**
     * @return DELIVER (the message waits, pending) instead of DROP or FAIL for X's PreAccept to an elector when a suspect
     *         recovery of X is planned, at {@link Schedule#suspectDeliverChance} keyed by X and the elector (R 14.5.2, the
     *         user's decision: a bias towards witnessing the feature already chosen); else the fate
     */
    private Schedule.Fate suspectDeliver(Round round, int op, Shard shard, Id node, Schedule.Fate fate)
    {
        if (schedule.suspectDeliverChance <= 0 || round.ballot != 0 || round.flow.kind != Flow.Kind.COORD
            || round.roundKind != Levels.RoundKind.PRE_ACCEPT || !shard.isInFastPath(node))
            return fate;
        boolean planned = false;
        for (SFlow flow : flows) planned |= flow.genes.type == Schedule.FlowType.REC && flow.genes.op == op && isSuspect(flow);
        if (!planned)
            return fate;
        boolean wait = unit(mixKey(schedule.levelsSeed ^ mixKey(("suspectDeliver:T" + op).hashCode()) ^ node.id * 0x9E3779B97F4A7C15L)) < schedule.suspectDeliverChance;
        counts.merge("levels suspect deliver " + (wait ? "waits" : fate.toString().toLowerCase()), 1, Integer::sum);
        return wait ? Schedule.Fate.DELIVER : fate;
    }

    /** (measurement; FaultFunnels' round search) the keys of the rounds opened so far, with their kinds, sorted; computes no key the engine has not */
    public java.util.SortedMap<String, Levels.RoundKind> openedRoundKeys()
    {
        java.util.TreeMap<String, Levels.RoundKind> out = new java.util.TreeMap<>();
        for (Round round : events.keySet())
        {
            String key = keys.get(round);
            if (key != null) out.put(key, round.roundKind);
        }
        return out;
    }

    /** (measurement) the key of a round, if the engine has computed it, else null */
    public @Nullable String computedKeyOf(Round round)
    {
        return keys.get(round);
    }

    /**
     * @return the run's schedule with every keyed draw it used made explicit (step 8): the genes of each round opened
     *         (with its shards' own, if per shard), each flow's and fault's anchor, each recovery's suspect feature on or
     *         off; replaying it takes the same decisions (DirectedBurn.assertLevelsMaterialised)
     */
    public Schedule materialised()
    {
        // (from the schedule as the run began: the director may redraw genes during the run)
        Schedule m = Schedule.parse(initialText);
        for (Round round : events.keySet())
        {
            String key = keyOf(round);
            if (key.matches(".*\\s.*") || m.roundGenes.containsKey(key)) continue;
            Levels.RoundKind kind = round.roundKind;
            Schedule.RoundGenes genes = Schedule.RoundGenes.parse(("x " + genesOf(key, kind).toText()).split(" "), 1);
            if (schedule.roundGenes.get(key) == null && perShard(key, genesOf(key, kind)))
            {
                String label = Roles.labelOf(round);
                int op = label == null ? -1 : opOf(label);
                List<Shard> shards = op < 0 ? null : context.shards(op);
                genes.shards = new ArrayList<>();
                for (int si = 1 ; shards != null && si < shards.size() ; ++si)
                    genes.shards.add(shardGenes(key, genesOf(key, kind), kind, si));
            }
            m.roundGenes.put(key, genes);
        }
        {
            for (SFlow flow : flows)
            {
                // (R63: an anchor the relation gene set is left to it: the materialised text keeps its relations line, which
                //  compiles it again; written as an explicit gene, the replay's relation found it taken and lost its starts,
                //  holds' scope and crash exemption)
                if (Relations.on(schedule) && !schedule.anchorGenes.containsKey(flow.genes.label()) && relations().anchors.containsKey(flow.genes.label()))
                    continue;
                if (flow.genes.type != Schedule.FlowType.COORD || flow.genes.op > 0)
                    m.anchorGenes.putIfAbsent(flow.genes.label(), (anchorOf.containsKey(flow) ? anchorOf.get(flow) : resolvedAnchor(flow, null)).spec());
            }
            int index = 0;
            for (Step part : faults)
                if (part.kind == StepKind.NODE_FAULT && part.fault != null)
                    m.anchorGenes.putIfAbsent("F" + index, faultAnchor(part, index++).spec());
        }
        for (SFlow flow : flows)
            if (flow.genes.type == Schedule.FlowType.REC && schedule.suspectChance > 0)
                m.suspectGenes.putIfAbsent(flow.genes.label(), isSuspect(flow) ? "on" : "off");
        for (Map.Entry<SFlow, Levels.Level> e : crashLevels.entrySet())
            m.crashReplyGenes.putIfAbsent(e.getKey().genes.label(), e.getValue().name());
        return Schedule.parse(m.toText());
    }

    /**
     * @return the inside level weights with the levels undefined for the pair (S after P, in a shard of the params, a
     *         cut of {@code members}) dropped, so that the draw renormalises over the defined ones (R-interleaving.md
     *         2.6, 10, 14.2) rather than falling back one step
     */
    private float[] definedInside(Levels.RoundKind kindS, Levels.RoundKind kindP, @Nullable Levels.Params params, int members)
    {
        float[] weights = schedule.insideLevelWeights.clone();
        float total = 0;
        for (Levels.Level level : Levels.INSIDE.values())
        {
            int target = params == null ? (level == Levels.Level.ALL ? members : level == Levels.Level.NONE ? 0 : Levels.VOID)
                                        : Levels.inside(level, kindS, kindP, params, members);
            if (target == Levels.VOID) weights[Levels.INSIDE.index(level)] = 0;
            total += weights[Levels.INSIDE.index(level)];
        }
        if (total <= 0) { java.util.Arrays.fill(weights, 0); weights[Levels.INSIDE.index(Levels.Level.NONE)] = 1; }
        return weights;
    }

    private static boolean pickedTo(Set<InFlight> picked, Id id)
    {
        for (InFlight m : picked) if (m.dst().equals(id)) return true;
        return false;
    }

    private float[] catchUpWeights(Levels.RoundKind kind)
    {
        switch (kind)
        {
            case PRE_ACCEPT: return schedule.catchUpPreAccept;
            case ACCEPT: case RECOVER: return schedule.catchUpAccept;
            case COMMIT: case APPLY: return schedule.catchUpCommit;
            default: return schedule.catchUpAux;
        }
    }

    /** @return the round's explicit genes, else genes drawn by a keyed hash of its key ({@link Schedule#drawnRoundGenes}) */
    Schedule.RoundGenes genesOf(String key, Levels.RoundKind kind)
    {
        Schedule.RoundGenes genes = schedule.roundGenes.get(key);
        return genes != null ? genes : schedule.drawnRoundGenes(key, kind);
    }

    final Map<Round, String> keys = new IdentityHashMap<>();

    /**
     * @return the round's key (R-interleaving.md 4.3): for a round of a scheduled flow about its own transaction, the
     *         flow's label, its kind ({@link #abbreviation}) and its occurrence among the flow's rounds of that kind in
     *         the order sent, e.g. {@code T0.COORD/AC#0}; else its {@link Round#key}
     */
    String keyOf(Round round)
    {
        String key = keys.get(round);
        if (key != null)
            return key;
        SFlow flow = flowOf(round.flow);
        String txn = Roles.labelOf(round);
        if (flow == null || txn == null || !txn.equals("T" + flow.genes.op))
        {
            key = round.key(Integer.MAX_VALUE);
        }
        else
        {
            String kind = abbreviation(round.kind);
            int n = 0;
            for (Round earlier : parts.rounds)
            {
                if (earlier == round) break;
                if (abbreviation(earlier.kind).equals(kind) && flowOf(earlier.flow) == flow && txn.equals(Roles.labelOf(earlier))) ++n;
            }
            key = flow.genes.label() + '/' + kind + '#' + n;
        }
        keys.put(round, key);
        return key;
    }

    /** @return a round kind's abbreviation in keys: PA, AC, CM (Commit, Stable, Read), AP, BR (BeginRecovery or BeginInvalidation), else the kind */
    static String abbreviation(String kind)
    {
        switch (Levels.RoundKind.of(kind))
        {
            case PRE_ACCEPT: return "PA";
            case ACCEPT: return "AC";
            case COMMIT: return "CM";
            case APPLY: return "AP";
            case RECOVER: return "BR";
            default: return kind;
        }
    }

    /** @return the cut: per shard of the round's transaction, the level's count of recipients, by the keyed rank; the sender's own request always */
    private Set<Id> cutOf(Round round, List<InFlight> requests, Schedule.RoundGenes genes, @Nullable java.util.function.Predicate<Id> head)
    {
        Set<Id> recipients = new HashSet<>();
        for (InFlight message : requests) recipients.add(message.dst());
        // (the sender processes its own request locally, never as a message: it is in the cut, and counts where it is a replica)
        Id self = round.flow.node;
        Set<Id> cut = new HashSet<>();
        if (self != null) cut.add(self);
        String label = Roles.labelOf(round);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        if (shards == null || shards.isEmpty() || (genes.cut == Levels.Level.ALL && !perShard(keyOf(round), genes)))
        {
            cut.addAll(recipients);
            return cut;
        }
        Levels.RoundKind kind = round.roundKind;
        accord.primitives.TxnId txnId = context.txnId(op);
        Set<Id> covered = new HashSet<>();
        for (int si = 0 ; si < shards.size() ; ++si)
        {
            Shard shard = shards.get(si);
            Schedule.ShardGenes sg = shardGenes(keyOf(round), genes, kind, si);
            Levels.Level cutLevel = sg == null ? genes.cut : sg.cut;
            float fraction = sg == null ? genes.fraction : sg.fraction;
            List<Id> members = new ArrayList<>();
            for (Id id : recipients) if (shard.contains(id)) members.add(id);
            if (self != null && shard.contains(self) && !members.contains(self)) members.add(self);
            covered.addAll(members);
            if (members.isEmpty()) continue;
            Levels.Params p = txnId == null ? Levels.Params.of(shard, accord.primitives.TxnId.FastPath.Unoptimised) : Levels.Params.of(shard, txnId.fastPath());
            boolean electors = cutLevel == Levels.Level.FAST;
            int target = target(cutLevel, fraction, kind, p, members.size());
            if (cutLevel != Levels.Level.NONE && self != null && members.contains(self) && target <= 1 && members.size() > 1)
            {
                // (a cut the sender alone meets reaches one other: R 14.5.1, the user's decision; knowledge levels still count it)
                target = 2;
                counts.merge("levels cut one other", 1, Integer::sum);
            }
            List<java.util.function.Predicate<Id>> heads = new ArrayList<>();
            if (relationHeadsNow != null)
            {
                // (the relation gene's knowledge-relative heads, first, in the shard holding its key: Relations)
                List<java.util.function.Predicate<Id>> rel = relationHeadsNow.containsKey(si) ? relationHeadsNow.get(si) : relationHeadsNow.get(-1);
                if (rel != null) for (java.util.function.Predicate<Id> h : rel) heads.add(electors ? id -> h.test(id) && shard.isInFastPath(id) : h);
            }
            if (head != null) heads.add(electors ? id -> head.test(id) && shard.isInFastPath(id) : head);
            java.util.function.Predicate<Id> role = cutHead(round, shard, si, members, self, op);
            if (role != null && schedule.neitherQuorum && round.ballot > 0 && lastCutHead.equals("NEITHER_COORD") && cutLevel != Levels.Level.NONE)
            {
                // (a recovery's quorum of neither coordinator: exactly a quorum, so that it is the quorum heard)
                int quorum = target(Levels.Level.QUORUM, fraction, kind, p, members.size());
                if (quorum != target) counts.merge("levels cut NEITHER_COORD quorum " + (quorum > target ? "raised" : "lowered"), 1, Integer::sum);
                target = quorum;
            }
            if (role != null) heads.add(electors ? id -> role.test(id) && shard.isInFastPath(id) : role);
            if (electors) heads.add(id -> shard.isInFastPath(id));
            List<Id> ranked = Roles.rank(members, heads, genes.cutSeed);
            if (schedule.seqHeadRank) cutRankOf.computeIfAbsent(round, ignore -> new ArrayList<>()).addAll(ranked);
            int have = 0;
            for (Id id : ranked) if (cut.contains(id) && (!electors || shard.isInFastPath(id))) ++have;
            for (Id id : ranked)
            {
                if (have >= target) break;
                if (cut.contains(id) || (electors && !shard.isInFastPath(id))) continue;
                cut.add(id);
                ++have;
            }
            if (have < target) counts.merge("levels cut short", 1, Integer::sum);
            if (role != null)
            {
                boolean in = false;
                for (Id id : members) if (!id.equals(self) && cut.contains(id) && role.test(id)) in = true;
                counts.merge("levels cut head " + lastCutHead + (in ? " in cut" : " not in cut"), 1, Integer::sum);
                if (lastCutHead.equals("X_COORD") && target - (members.contains(self) ? 1 : 0) == 1)
                    counts.merge("levels cut head X_COORD one other " + (cut.contains(context.coordinator(op)) ? "is X's coordinator" : "is not X's coordinator"), 1, Integer::sum);
            }
        }
        // (recipients outside the transaction's shards, e.g. of another epoch, are reached with the cut)
        for (Id id : recipients) if (!covered.contains(id)) cut.add(id);
        return cut;
    }

    // (the cut and catch-up heads: Roles.CUT_HEADS and Roles.CATCH_UP_HEADS, R-simplify.md P5)

    /**
     * @return a catch-up top-up's head role (R-interleaving.md 3.4: ANY, X_COORD, Y_COORD, the coordinators of the other
     *         issued transactions sharing a key with X), keyed by P and shard, drawn among present roles; null for ANY
     */
    private @Nullable java.util.function.Predicate<Id> catchUpHead(String keyP, int si, int op, List<InFlight> candidates)
    {
        float[] w = schedule.catchUpHeadWeights;
        if (w == null || op < 0 || candidates.isEmpty())
            return null;
        Id xCoord = context.coordinator(op);
        int[] own = context.keys(op);
        Set<Id> yCoords = new HashSet<>();
        for (int y = 0 ; y < context.txnCount() ; ++y)
            if (y != op && context.txnId(y) != null && (own == null || Anchor.sharesKey(own, context.keys(y)))) yCoords.add(context.coordinator(y));
        yCoords.remove(xCoord);
        List<java.util.function.Predicate<Id>> roles = List.of(id -> true, id -> id.equals(xCoord), yCoords::contains);
        float[] present = w.clone();
        for (int i = 1 ; i < roles.size() && i < present.length ; ++i)
        {
            boolean any = false;
            for (InFlight m : candidates) if (roles.get(i).test(m.dst())) { any = true; break; }
            if (!any) present[i] = 0;
        }
        double u = unit(mixKey(schedule.levelsSeed ^ mixKey(("topup:" + keyP).hashCode()) ^ ((long) si << 32)));
        int drawn = pick(w, u), actual = pick(present, u);
        if (drawn != actual) counts.merge("levels catch-up head " + Roles.CATCH_UP_HEADS.label(drawn) + " void-absent", 1, Integer::sum);
        if (actual == 0)
            return null;
        counts.merge("levels catch-up head " + Roles.CATCH_UP_HEADS.label(actual) + " drawn", 1, Integer::sum);
        return roles.get(actual);
    }
    /** the role of the last head drawn by {@link #cutHead} (for its counts) */
    private String lastCutHead = "ANY";

    /**
     * @return the cut's rank head role in the shard (R-interleaving.md 3.4, 10; the user's condition on 14.5.1: delivery
     *         to a particular coordinator stays an explicit choice), keyed by round and shard, drawn among the roles
     *         some member other than the sender has (the absent ones renormalised away; counted void-absent if the draw
     *         over all weights named one); null for ANY. X_COORD is X's original coordinator; P_COORD the sender of X's
     *         latest earlier round of another flow; WITNESS(latest P) a member X's latest earlier round reached
     */
    private @Nullable java.util.function.Predicate<Id> cutHead(Round round, Shard shard, int si, List<Id> members, @Nullable Id self, int op)
    {
        float[] w = schedule.cutHeadWeights;
        if ((w == null && schedule.neitherHeadChances == null) || op < 0)
            return null;
        boolean others = false;
        for (Id id : members) others |= !id.equals(self);
        if (!others)
            return null; // (no member but the sender: no choice to make)
        java.util.function.Predicate<Id> neither = neitherHead(round, si, members, self, op);
        if (neither != null || w == null)
            return neither;
        String x = "T" + op;
        Id xCoord = context.coordinator(op);
        Round latestP = null;
        Id pCoord = null;
        for (Round r : parts.rounds)
        {
            if (r == round) break;
            if (!x.equals(Roles.labelOf(r))) continue;
            latestP = r;
            if (r.flow != round.flow && r.flow.node != null) pCoord = r.flow.node;
        }
        Round lp = latestP;
        Id pc = pCoord;
        // (Y_COORD, R-gaps.md G5: the coordinators of other issued transactions sharing a key with X, as catchUpHead's;
        //  drawn only with an eighth weight)
        Set<Id> yCoords = new HashSet<>();
        if (w.length > 7)
        {
            int[] own = context.keys(op);
            for (int y = 0 ; y < context.txnCount() ; ++y)
                if (y != op && context.txnId(y) != null && (own == null || Anchor.sharesKey(own, context.keys(y)))) yCoords.add(context.coordinator(y));
            yCoords.remove(xCoord);
        }
        List<java.util.function.Predicate<Id>> roles = List.of(
            id -> true,
            id -> shard.isInFastPath(id),
            id -> !shard.isInFastPath(id),
            id -> id.equals(xCoord),
            id -> id.equals(pc),
            id -> lp != null && Roles.witness(lp, id),
            id -> lp != null && !Roles.witness(lp, id),
            yCoords::contains);
        if (schedule.placeCoord == Schedule.PlaceCoord.LOW && round.ballot > 0)
        {
            // (a recovery's round: X's original coordinator, which knows the most, as a head only rarely)
            w = w.clone();
            w[3] = Math.min(w[3], schedule.recoveryCoordHeadWeight);
            if (xCoord.equals(pc)) w[4] = Math.min(w[4], schedule.recoveryCoordHeadWeight);
        }
        float[] present = w.clone();
        for (int i = 1 ; i < roles.size() && i < present.length ; ++i)
        {
            boolean any = false;
            for (Id id : members) if (!id.equals(self) && roles.get(i).test(id)) { any = true; break; }
            if (!any) present[i] = 0;
        }
        double u = unit(mixKey(schedule.levelsSeed ^ mixKey(("head:" + keyOf(round)).hashCode()) ^ ((long) si << 32)));
        int drawn = pick(w, u), actual = pick(present, u);
        if (drawn != actual) counts.merge("levels cut head " + Roles.CUT_HEADS.label(drawn) + " void-absent", 1, Integer::sum);
        lastCutHead = Roles.CUT_HEADS.label(actual);
        if (actual == 0)
            return null;
        counts.merge("levels cut head " + Roles.CUT_HEADS.label(actual) + " drawn", 1, Integer::sum);
        return roles.get(actual);
    }

    /**
     * @return the NEITHER_COORD head (members that are neither X's original coordinator nor another issued transaction's
     *         sharing a key with X), if drawn at {@link Schedule#neitherHeadChances} (own keyed draw per round and
     *         shard) and some member other than the sender has it; else null
     */
    private @Nullable java.util.function.Predicate<Id> neitherHead(Round round, int si, List<Id> members, @Nullable Id self, int op)
    {
        float[] chances = schedule.neitherHeadChances;
        if (chances == null || chances.length == 0)
            return null;
        float chance = chances[Math.min(round.ballot > 0 ? 1 : 0, chances.length - 1)];
        if (chance <= 0)
            return null;
        Id xCoord = context.coordinator(op);
        int[] own = context.keys(op);
        Set<Id> coords = new HashSet<>();
        coords.add(xCoord);
        for (int y = 0 ; y < context.txnCount() ; ++y)
            if (y != op && context.txnId(y) != null && (own == null || Anchor.sharesKey(own, context.keys(y)))) coords.add(context.coordinator(y));
        java.util.function.Predicate<Id> neither = id -> !coords.contains(id);
        boolean present = false;
        for (Id id : members) present |= !id.equals(self) && neither.test(id);
        if (!present)
            return null;
        if (unit(mixKey(schedule.levelsSeed ^ mixKey(("neither:" + keyOf(round)).hashCode()) ^ ((long) si << 32))) >= chance)
            return null;
        lastCutHead = "NEITHER_COORD";
        neitherHeaded.add(round);
        counts.merge("levels cut head NEITHER_COORD drawn " + (round.ballot > 0 ? "recovery" : "coordinator"), 1, Integer::sum);
        return neither;
    }

    /** recovery rounds some shard of whose cut was headed NEITHER_COORD (measurement) */
    private final Set<Round> neitherHeaded = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<Round> partDone = Collections.newSetFromMap(new IdentityHashMap<>());

    /**
     * measurement (Track A, R36 (1)): when a recovery flow sends a round after its BEGIN round, where its heard quorum
     * (BEGIN's replies delivered by now, and the recoverer) gained a coordinator (X's or another key-sharing
     * transaction's), per shard: the recoverer is one, the cut held one, or a reply from outside the cut (a late part);
     * else NEITHER. Split by whether the cut was headed NEITHER_COORD
     */
    private void partAtNext(Round next)
    {
        Round begin = null;
        for (Round r : parts.rounds)
        {
            if (r == next) break;
            if (r.flow == next.flow && r.ballot == next.ballot && r.roundKind == Levels.RoundKind.RECOVER) begin = r;
        }
        if (begin == null || !partDone.add(begin)) return;
        String label = Roles.labelOf(begin);
        int op = label == null ? -1 : opOf(label);
        List<Shard> shards = op < 0 ? null : context.shards(op);
        Set<Id> cut = cutOfRound.get(begin);
        if (shards == null || cut == null) return;
        int[] own = context.keys(op);
        Set<Id> coords = new HashSet<>();
        coords.add(context.coordinator(op));
        for (int y = 0 ; y < context.txnCount() ; ++y)
            if (y != op && context.txnId(y) != null && (own == null || Anchor.sharesKey(own, context.keys(y)))) coords.add(context.coordinator(y));
        Id self = begin.flow.node;
        String head = neitherHeaded.contains(begin) ? "headed" : "unheaded";
        for (Shard shard : shards)
        {
            int others = 0, inCut = 0, heardN = 0;
            for (Id id : shard.nodes) if (!coords.contains(id)) ++others;
            boolean heardHas = false, lateHas = false;
            for (Id id : shard.nodes)
            {
                boolean c = cut.contains(id), h = id.equals(self) || begin.replyDelivered.containsKey(id);
                if (c) ++inCut;
                if (h) ++heardN;
                if (!coords.contains(id) || id.equals(self)) continue;
                heardHas |= h;
                lateHas |= h && !c;
            }
            int quorum = shard.recoveryQuorumSize;
            String stage = self != null && coords.contains(self) ? "recoverer a coordinator"
                         : others < quorum ? "too few non-coordinator replicas"
                         : !heardHas ? "NEITHER"
                         : lateHas ? "a coordinator heard from outside the cut"
                         : "a coordinator in the cut (cut " + (inCut > quorum ? "above" : inCut == quorum ? "at" : "below") + " quorum)";
            counts.merge("levels part recovery Q " + head + ": " + stage, 1, Integer::sum);
            if (stage.equals("NEITHER") || stage.startsWith("a coordinator"))
                counts.merge("levels part recovery Q " + head + ": heard " + (heardN > quorum ? "above" : heardN == quorum ? "at" : "below") + " quorum", 1, Integer::sum);
        }
    }

    private int target(Levels.Level cutLevel, float fraction, Levels.RoundKind kind, Levels.Params p, int members)
    {
        int target;
        switch (cutLevel)
        {
            case ONE: target = 1; break;
            case QUORUM_1: target = Levels.reach(Levels.Level.QUORUM_1, kind, p); break;
            case QUORUM: target = Levels.reach(Levels.Level.QUORUM, kind, p); break;
            case FAST: target = Levels.reach(Levels.Level.FAST, kind, p); break;
            case RANDOM: target = (int) Math.ceil(fraction * members); break;
            case NONE: target = 0; break;
            default: target = members;
        }
        if (target == Levels.VOID)
        {
            counts.merge("levels cut void " + cutLevel + " " + kind, 1, Integer::sum);
            target = 1;
        }
        return Math.max(0, Math.min(target, members));
    }

    private static int pick(float[] weights, double u)
    {
        float total = 0;
        for (float w : weights) total += w;
        double r = u * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0 && weights[i] > 0) return i;
        }
        for (int i = weights.length - 1 ; i >= 0 ; --i) if (weights[i] > 0) return i;
        return 0;
    }

    static double unitOf(long hash) { return unit(hash); }
    static int pickOf(float[] weights, double u) { return pick(weights, u); }

    private static double unit(long hash)
    {
        return (hash >>> 11) * 0x1.0p-53;
    }

    static long mixKey(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    @Override
    public Map<String, Integer> stats()
    {
        Map<String, Integer> stats = super.stats();
        stats.put("levels events", (int) eventCount);
        stats.put("levels pending at end", pendingSet.size());
        return stats;
    }
}
