package accord.test.impl.directed;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.test.impl.directed.QuorumAudit.Audit;
import accord.test.impl.directed.schedule.Flow;
import accord.test.impl.directed.schedule.Round;
import accord.topology.Shard;

/**
 * Participation structure of quorums (Track A, plans/tracks/A-control.md, 2026-11-30 (2)): which original
 * coordinators are in which quorums, and how competing transactions' quorums overlap. Counts prefixed "part", per
 * shard and per pair of conflicting transactions X and Y (sharing the shard, one witnessing the other) whose original
 * PreAccepts were both sent. Measurement only.
 * <ul>
 *   <li>a recovery (or invalidation) of X: its quorum Q holds X's coordinator, Y's, both or NEITHER; NEITHER's
 *       conjunctions: Q vs X's heard decision quorum at minimal overlap (excess 0), and Q vs X's decision frontier;</li>
 *   <li>X's heard decision quorum (the Accept replies its coordinator heard at ballot 0, else its PreAccept's if a
 *       fast quorum of electors was heard) vs Y's heard PreAccept quorum (Y sent later): the common voters, minimal
 *       or not, and a single common voter's role and order (X's decision round delivered first or not).</li>
 * </ul>
 */
@SuppressWarnings("unchecked")
final class QuorumParticipation
{
    private QuorumParticipation() {}

    static void audit(Audit a)
    {
        int n = a.context.txnCount();
        List<List<Flow>> recoveries = new ArrayList<>();
        for (int op = 0 ; op < n ; ++op) recoveries.add(new ArrayList<>());
        for (Flow flow : a.flows)
        {
            int op = Audit.opOf(flow.txn());
            if (flow.ballot() > 0 && op >= 0 && op < n) recoveries.get(op).add(flow);
        }
        for (int x = 0 ; x < n ; ++x)
        {
            TxnId xi = a.context.txnId(x);
            Round px = xi == null ? null : a.preAccept("T" + x);
            if (px == null) continue;
            Id cx = a.context.coordinator(x);
            for (Shard shard : a.context.shards(x))
            {
                Object[] dq = decisionQuorum(a, x, xi, px, shard);
                for (int y = 0 ; y < n ; ++y)
                {
                    if (y == x || !conflicts(a, x, y, shard)) continue;
                    Round py = a.preAccept("T" + y);
                    if (py == null) continue;
                    Id cy = a.context.coordinator(y);
                    if (cy != null && cy.equals(cx)) cy = null;
                    boolean cxIn = cx != null && shard.contains(cx), cyIn = cy != null && shard.contains(cy);
                    // recoveries of X: their quorums against the pair's two coordinators
                    for (Flow rec : recoveries.get(x))
                    {
                        String kind = rec.label(Integer.MAX_VALUE).contains("INV") ? "inv" : "rec";
                        Map<Id, Long> q = a.quorum(rec, a.context.shards(x));
                        if (q == null) continue;
                        if (!cxIn || !cyIn) { a.count("part " + kind + " Q per pair: a coordinator not a replica"); continue; }
                        boolean hasX = q.containsKey(cx), hasY = q.containsKey(cy);
                        String coords = hasX && hasY ? "both" : hasX ? "X's only" : hasY ? "Y's only" : "NEITHER";
                        a.count("part " + kind + " Q per pair: " + coords);
                        if (!coords.equals("NEITHER")) continue;
                        a.count("part " + kind + " Q NEITHER: recoverer " + (rec.node == null ? "?" : rec.node.equals(cx) ? "X's coordinator" : rec.node.equals(cy) ? "Y's coordinator" : "another node"));
                        if (dq != null) a.count("part " + kind + " Q NEITHER: vs X's heard decision quorum (" + dq[1] + ") excess " + Audit.excess(excessOf(q, (Map<Id, Long>) dq[0], shard)));
                        long decided = a.firstDecisionSent("T" + x);
                        long begun = Long.MAX_VALUE;
                        for (Long t : q.values()) begun = Math.min(begun, t);
                        if (decided < 0 || decided >= begun) a.count("part " + kind + " Q NEITHER: begun before X's decision was sent");
                        else
                        {
                            int know = 0, members = 0;
                            for (Map.Entry<Id, Long> e : q.entrySet())
                            {
                                if (!shard.contains(e.getKey())) continue;
                                ++members;
                                long at = a.decisionKnownAt("T" + x, e.getKey());
                                if (at >= 0 && at <= e.getValue()) ++know;
                            }
                            a.count("part " + kind + " Q NEITHER: after X's decision was sent, Q " + (know == 0 ? "none know" : know == members ? "all know" : "straddles"));
                        }
                    }
                    // X's heard decision quorum vs Y's heard PreAccept quorum (the replies Y's coordinator heard before its next round)
                    if (dq == null || px.sentAt > py.sentAt) continue;
                    Map<Id, Long> hx = (Map<Id, Long>) dq[0], hy = heard(a, py, shard);
                    if (hy.isEmpty()) continue;
                    Round dr = (Round) dq[2];
                    int common = 0, xFirst = 0;
                    Id only = null;
                    for (Id id : shard.nodes)
                    {
                        if (!hx.containsKey(id) || !hy.containsKey(id)) continue;
                        ++common; only = id;
                        Long dX = id.equals(dr.flow.node) ? Long.valueOf(dr.sentAt) : dr.delivered.get(id), dY = id.equals(py.flow.node) ? Long.valueOf(py.sentAt) : py.delivered.get(id);
                        if (dX != null && dY != null && dX < dY) ++xFirst;
                    }
                    int e = common - Math.max(0, hx.size() + hy.size() - shard.nodes.size());
                    String first = common == 0 ? "" : xFirst == common ? ", X first at all" : xFirst == 0 ? ", X first at none" : ", X first at some";
                    a.count("part pair heard: X's decision (" + dq[1] + ") vs Y's PA quorum: common " + (common >= 3 ? "3+" : common) + (e == 0 ? " (minimal)" : ""));
                    if (common == 1)
                        a.count("part pair heard: the single common voter is " + (only.equals(cx) ? "X's coordinator" : only.equals(cy) ? "Y's coordinator" : "neither coordinator") + first);
                }
            }
        }
    }

    /**
     * Coordinators that never sent a round after their PreAccept (QuorumAudit's "coord path: no next round"), by
     * reason: the coordinator crashed (and whether it had heard a slow quorum in every shard by then), X decided by
     * another flow, a recovery of X begun with X undecided, or neither (with whether a slow quorum of replies was
     * ever heard in every shard)
     */
    static void stalls(Audit a)
    {
        for (int x = 0 ; x < a.context.txnCount() ; ++x)
        {
            TxnId xi = a.context.txnId(x);
            Round px = xi == null ? null : a.preAccept("T" + x);
            if (px == null) continue;
            Round next = null;
            for (Round round : a.rounds)
                if (round.flow == px.flow && round.sentAt > px.sentAt && round.ballot == 0) { next = round; break; }
            if (next != null) continue;
            long crashed = a.crashedAt.applyAsLong(x);
            boolean quorum = true;
            for (Shard shard : a.context.shards(x))
            {
                int n = 0;
                for (Map.Entry<Id, Long> e : heard(a, px, shard).entrySet()) if (crashed < 0 || e.getValue() <= crashed) ++n;
                quorum &= n >= shard.slowQuorumSize;
            }
            boolean recovered = false;
            for (Flow flow : a.flows) recovered |= flow.ballot() > 0 && ("T" + x).equals(flow.txn());
            long decided = a.firstDecisionSent("T" + x);
            String q = quorum ? "a slow quorum heard" : "short of a slow quorum";
            String reason = crashed >= 0 ? "crashed, " + q + " by then"
                          : decided >= 0 ? "X decided by another flow, " + q
                          : recovered ? "a recovery of X begun, X undecided, " + q
                          : "no crash, no recovery, X undecided, " + q;
            a.count("part coord stall: " + reason);
        }
    }

    /**
     * (measurement) Coordinators that never sent a round after their PreAccept, by how their coordination ended: the
     * first of the coordinator's reply to its client (its coordination failed: preempted, i.e. a PreAcceptNack heard;
     * timed out; failed requests; or invalidated) and its crash, else the run's end; for a crash or the run's end, the
     * PreAccept's state then (all replies heard, a slow quorum heard in every shard with electors' replies outstanding,
     * short of a slow quorum), whether X was by then decided by another flow (superseded) or a recovery of X begun, and
     * per outstanding replier where its exchange was (request in flight, dropped, failed; reply in flight, dropped;
     * marked slow)
     */
    static void stallOutcomes(Audit a)
    {
        for (int x = 0 ; x < a.context.txnCount() ; ++x)
        {
            TxnId xi = a.context.txnId(x);
            Round px = xi == null ? null : a.preAccept("T" + x);
            if (px == null) continue;
            boolean hasNext = false;
            for (Round round : a.rounds)
                if (round.flow == px.flow && round.sentAt > px.sentAt && round.ballot == 0) { hasNext = true; break; }
            if (hasNext) continue;
            long crashed = a.crashedAt.applyAsLong(x);
            long replied = px.flow.clientReplyAt;
            String outcome;
            if (px.flow.clientReply != null && (crashed < 0 || replied <= crashed))
            {
                boolean nack = false, timedOut = false, failed = false;
                for (Map.Entry<Id, String> e : px.replyKind.entrySet())
                {
                    Long at = px.replyDelivered.get(e.getKey());
                    nack |= e.getValue().contains("Nack") && at != null && at <= replied;
                }
                for (Long at : px.timedOut.values()) timedOut |= at <= replied;
                for (Long at : px.failed.values()) failed |= at <= replied;
                String status = px.flow.clientReply;
                outcome = status.equals("Invalidated") ? "invalidated (told the client)"
                        : !status.equals("HeartBeat") ? "replied " + status
                        : nack ? "preempted by a recovery ballot (a PreAcceptNack heard)"
                        : timedOut ? "timed out"
                        : failed ? "failed requests"
                        : "failed, other";
                a.count("part coord end: " + outcome);
                if (nack) preempted(a, x, px, replied);
                continue;
            }
            long end = crashed >= 0 ? crashed : Long.MAX_VALUE;
            long decided = a.firstDecisionSent("T" + x);
            boolean recovered = false;
            for (Round round : a.rounds)
                recovered |= round.ballot > 0 && round.sentAt <= end && ("T" + x).equals(Audit.txnOf(round));
            // the PreAccept's state at the end, and where each outstanding exchange was
            int state = 3; // 3 all heard, 2 a slow quorum in every shard, electors outstanding, 1 short of a slow quorum
            List<String> where = new ArrayList<>();
            for (Shard shard : a.context.shards(x))
            {
                int ok = 0, outstanding = 0;
                for (Id id : shard.nodes)
                {
                    if (id.equals(px.flow.node)) { ++ok; continue; }
                    if (!px.sent.containsKey(id)) continue;
                    Long r = px.replyDelivered.get(id);
                    if (r != null && r <= end) { if (!px.replyKind.containsKey(id)) ++ok; continue; }
                    ++outstanding;
                    String w = at(px.failed, id, end) ? "request failed"
                             : at(px.dropped, id, end) ? "request dropped"
                             : !at(px.delivered, id, end) ? "request in flight"
                             : at(px.replyDropped, id, end) ? "reply dropped"
                             : px.replied.containsKey(id) && px.replied.get(id) <= end ? "reply in flight" : "delivered, not yet replied";
                    if (at(px.timedOut, id, end)) w += ", timed out";
                    else if (at(px.slow, id, end)) w += ", marked slow";
                    if (shard.isInFastPath(id)) w += ", elector";
                    where.add(w);
                }
                int s = outstanding == 0 ? 3 : ok >= shard.slowQuorumSize ? 2 : 1;
                state = Math.min(state, s);
            }
            String st = state == 3 ? "all replies heard" : state == 2 ? "a slow quorum heard, replies outstanding" : "short of a slow quorum";
            String why = decided >= 0 && decided <= end ? ", superseded (X decided by another flow)" : recovered ? ", a recovery of X begun" : "";
            outcome = (crashed >= 0 ? "crashed" : "run ended") + ": " + st + why;
            a.count("part coord end: " + outcome);
            for (String w : where)
                a.count("part coord end awaiting (" + (crashed >= 0 ? "crashed" : "run ended") + ", " + (state == 2 ? "slow quorum" : "short") + "): " + w);
        }
    }

    /**
     * (measurement) a preempted coordinator: whether it had heard a slow quorum (in every shard) before the first
     * PreAcceptNack, whether the nacking replica's PreAccept was delivered after that (a straggler), and the preempting
     * recovery's round (the first at a recovery ballot delivered at the nacker before the PreAccept): its flow's kind,
     * and whether it was sent before or after the slow quorum was heard
     */
    private static void preempted(Audit a, int x, Round px, long replied)
    {
        Id nacker = null;
        long first = Long.MAX_VALUE;
        for (Map.Entry<Id, String> e : px.replyKind.entrySet())
        {
            Long at = px.replyDelivered.get(e.getKey());
            if (e.getValue().contains("Nack") && at != null && at <= replied && at < first) { first = at; nacker = e.getKey(); }
        }
        if (nacker == null) return;
        long quorumAt = slowQuorumAt(a, x, px, null);
        a.count("part coord preempted: at the Nack, " + (quorumAt < first ? "a slow quorum heard, awaiting the fast path's outcome" : "short of a slow quorum"));
        Long paAt = px.delivered.get(nacker);
        a.count("part coord preempted: the nacker's PreAccept delivered " + (paAt == null ? "never (?)" : paAt > quorumAt ? "after the slow quorum was heard (a straggler)" : "before the slow quorum was heard")
                + ", " + (paAt == null ? "" : paAt - px.sentAt <= 20 ? "within 20 calls of the send" : paAt - px.sentAt <= 100 ? "21-100 calls after the send" : "over 100 calls after the send"));
        Round rec = null;
        for (Round round : a.rounds)
        {
            if ((round.ballot == 0 && round.flow.ballot() == 0) || round.flow == px.flow || !("T" + x).equals(Audit.txnOf(round))) continue;
            Long d = round.delivered.get(nacker), by = px.replied.get(nacker);
            if (d != null && (by == null || d <= by) && (rec == null || round.sentAt < rec.sentAt)) rec = round;
        }
        a.count("part coord preempted: the recovery's round " + (rec == null ? "not found (none of X's other flows delivered there before the reply)"
                : rec.kind + " of a " + rec.flow.kind + " flow" + (rec.flow.node != null && rec.flow.node.equals(px.flow.node) ? " at the coordinator" : "")
                  + ", sent " + (rec.sentAt < px.sentAt ? "before the PreAccept" : rec.sentAt < quorumAt ? "before the slow quorum was heard" : "after the slow quorum was heard")));
    }

    /** @return the call at which the coordinator had heard a slow quorum of PreAcceptOks in every shard (MAX if never); its last replier in {@code last[0]} */
    private static long slowQuorumAt(Audit a, int x, Round px, @javax.annotation.Nullable Id[] last)
    {
        long quorumAt = Long.MIN_VALUE;
        for (Shard shard : a.context.shards(x))
        {
            List<Map.Entry<Id, Long>> ok = new ArrayList<>();
            if (px.flow.node != null && shard.contains(px.flow.node)) ok.add(Map.entry(px.flow.node, px.sentAt));
            for (Map.Entry<Id, Long> e : px.replyDelivered.entrySet())
                if (shard.contains(e.getKey()) && !px.replyKind.containsKey(e.getKey()) && !e.getKey().equals(px.flow.node)) ok.add(e);
            ok.sort(Map.Entry.comparingByValue());
            long at = ok.size() < shard.slowQuorumSize ? Long.MAX_VALUE : ok.get(shard.slowQuorumSize - 1).getValue();
            if (at > quorumAt)
            {
                quorumAt = at;
                if (last != null) last[0] = at == Long.MAX_VALUE ? null : ok.get(shard.slowQuorumSize - 1).getKey();
            }
        }
        return quorumAt;
    }

    /**
     * (measurement) every original coordinator's PreAccept: the race between its slow quorum (heard in every shard) and
     * the first round of a recovery or invalidation of X sent by another flow; how many calls after the send the quorum
     * was heard; and the decision category that delivered the request whose reply completed it
     */
    static void quorumRace(Audit a)
    {
        Map<Long, String> category = new HashMap<>();
        if (a.decisions != null)
            for (accord.test.impl.directed.schedule.Rounds.DecisionRecord d : a.decisions) category.putIfAbsent(d.call, d.category);
        for (int x = 0 ; x < a.context.txnCount() ; ++x)
        {
            TxnId xi = a.context.txnId(x);
            Round px = xi == null ? null : a.preAccept("T" + x);
            if (px == null) continue;
            Id[] last = new Id[1];
            long quorumAt = slowQuorumAt(a, x, px, last);
            long recAt = Long.MAX_VALUE;
            for (Round round : a.rounds)
                if ((round.ballot > 0 || round.flow.ballot() > 0) && round.flow != px.flow && ("T" + x).equals(Audit.txnOf(round))) recAt = Math.min(recAt, round.sentAt);
            // overtaking: a replica at which a request of another flow's recovery (or invalidation) of X, sent after the
            // PreAccept, was delivered before it (or while it was never delivered)
            for (Id id : px.sent.keySet())
            {
                if (id.equals(px.flow.node)) continue;
                Long pa = px.delivered.get(id);
                boolean overtaken = false;
                for (Round round : a.rounds)
                {
                    if ((round.ballot == 0 && round.flow.ballot() == 0) || round.flow == px.flow || !("T" + x).equals(Audit.txnOf(round)) || round.sentAt <= px.sentAt) continue;
                    Long d = round.delivered.get(id);
                    overtaken |= d != null && (pa == null || d < pa);
                }
                if (overtaken)
                    a.count("part coord PA overtaken at a replica by a later recovery request: the PA " + (pa != null ? "delivered later" : at(px.dropped, id, Long.MAX_VALUE) ? "dropped" : at(px.failed, id, Long.MAX_VALUE) ? "failed" : "never delivered"));
            }
            boolean q = quorumAt != Long.MAX_VALUE, r = recAt != Long.MAX_VALUE;
            a.count("part coord race: " + (q && r ? (quorumAt < recAt ? "slow quorum heard, then a recovery began" : "a recovery began, then the slow quorum heard")
                                           : q ? "slow quorum heard, no recovery" : r ? "a recovery began, no slow quorum heard" : "neither"));
            if (!q) continue;
            long d = quorumAt - px.sentAt;
            a.count("part coord quorum heard after: " + (d <= 10 ? "0-10 calls" : d <= 30 ? "11-30 calls" : d <= 100 ? "31-100 calls" : "over 100 calls"));
            Long delivered = last[0] == null || last[0].equals(px.flow.node) ? null : px.delivered.get(last[0]);
            if (delivered != null)
            {
                String c = category.getOrDefault(delivered, "?");
                a.count("part coord quorum's last request by: " + (c.length() > 40 ? c.substring(0, 40) : c) + (delivered == px.sentAt ? " (at the send)" : ""));
            }
        }
    }

    /**
     * (measurement) the fast path of each original coordinator that sent a next round after its PreAccept (a fast
     * decision, or an Accept), per shard of X: the first event that cost the fast path (under the default
     * IF_ANY_DELAYED_OR_REJECTED, once a slow quorum is heard any elector's slow vote, rejection, failure, timeout or
     * slow mark abandons it): its kind; the electors' fast votes heard before the next round against the fast quorum;
     * whether the electors' fast votes ever cast reach the fast quorum (the fast path was achievable had the
     * coordinator waited for them all, so it was lost to delivery or timing) or not (lost to the votes); and, per
     * elector unheard at the next round, where its exchange was and, if its request was delivered at all, the
     * decision category that delivered it (cut, sequence segment, liveness rule)
     */
    static void fastPath(Audit a)
    {
        Map<Long, String> category = new HashMap<>();
        if (a.decisions != null)
            for (accord.test.impl.directed.schedule.Rounds.DecisionRecord d : a.decisions) category.putIfAbsent(d.call, d.category);
        for (int x = 0 ; x < a.context.txnCount() ; ++x)
        {
            TxnId xi = a.context.txnId(x);
            Round px = xi == null ? null : a.preAccept("T" + x);
            if (px == null) continue;
            Round next = null;
            for (Round round : a.rounds)
                if (round.flow == px.flow && round.sentAt > px.sentAt && round.ballot == 0 && (next == null || round.sentAt < next.sentAt)) next = round;
            if (next == null) continue;
            boolean fast = !next.kind.equals("ACCEPT") && !next.kind.equals("NOT_ACCEPT");
            if (next.kind.equals("NOT_ACCEPT")) continue;
            String path = fast ? "fast" : String.valueOf(next.acceptKind);
            long by = next.sentAt;
            for (Shard shard : a.context.shards(x))
            {
                int fq = shard.fastQuorumSize(xi), heardFast = 0, everFast = 0, castFast = 0, never = 0;
                long negAt = Long.MAX_VALUE;
                String neg = "none";
                Id negBy = null;
                List<String> neverWhy = new ArrayList<>();
                List<String> unheard = new ArrayList<>();
                for (Id id : shard.nodes)
                {
                    if (!shard.isInFastPath(id)) continue;
                    boolean self = id.equals(px.flow.node);
                    Long r = px.replyDelivered.get(id);
                    if (self && r == null) r = px.sentAt;
                    Boolean fv = px.fastVote.get(id);
                    boolean nack = px.replyKind.containsKey(id);
                    boolean isFast = !nack && (fv == null ? self : fv);
                    if (r != null && isFast) ++everFast;
                    boolean cast = self || px.replied.containsKey(id);
                    if (cast && isFast) ++castFast;
                    if (!cast) ++never;
                    if (!cast) neverWhy.add(at(px.failed, id, Long.MAX_VALUE) ? "request failed (fate FAIL)" : at(px.dropped, id, Long.MAX_VALUE) ? "request dropped" : px.delivered.containsKey(id) ? "delivered, never replied" : "never delivered (held to the end)");
                    if (r != null && r <= by && isFast) ++heardFast;
                    // the events that cost the fast path, at this elector
                    if (r != null && !isFast && r < negAt) { negAt = r; neg = nack ? "a Nack" : Boolean.TRUE.equals(px.rejectedVote.get(id)) ? "a rejected vote" : "a slow vote"; negBy = id; }
                    Long f = px.failed.get(id), t = px.timedOut.get(id), sl = px.slow.get(id);
                    if (f != null && f < negAt) { negAt = f; neg = "a failed request (fate FAIL)"; negBy = null; }
                    if (t != null && t < negAt) { negAt = t; neg = "a timeout"; negBy = null; }
                    if (sl != null && sl < negAt) { negAt = sl; neg = "a slow mark"; negBy = null; }
                    if (r == null || r > by)
                    {
                        Long d = px.delivered.get(id);
                        String w = at(px.failed, id, by) ? "request failed"
                                 : at(px.dropped, id, by) ? "request dropped"
                                 : d == null || d > by ? "request held" + (d == null ? ", never delivered" : ", delivered later by " + cat(category, d))
                                 : at(px.replyDropped, id, by) ? "reply dropped"
                                 : "reply held (request by " + cat(category, d) + ")";
                        if (at(px.slow, id, by)) w += ", marked slow";
                        unheard.add(w);
                    }
                }
                String lost = fast ? "" : negAt <= by ? neg : "no negative event before the Accept";
                a.count("part coord fast " + (fast ? "path taken" : "path lost: " + lost) + ", electors' fast votes heard " + (heardFast >= fq ? ">= fq" : "fq-" + (fq - heardFast))
                        + ", ever " + (everFast >= fq ? ">= fq (achievable)" : "< fq"));
                if (!fast)
                {
                    String why = castFast >= fq ? "achievable: fast votes cast >= fq" : castFast + never >= fq ? "short by delivery: electors never replied" : "short by votes: slow votes cast";
                    a.count("part coord fast path lost by: " + lost + " (" + why + ")");
                    a.count("part coord fast path lost: " + why);
                    if (castFast < fq && castFast + never >= fq)
                    {
                        for (String w : neverWhy) a.count("part coord fast path short by delivery, elector never replied: " + w);
                        // (the electors unheard at the next round, by state then: their request held undelivered, delivered but the reply not heard, or lost)
                        int held = 0, replyPending = 0, lostThen = 0;
                        for (String w : unheard) { if (w.startsWith("request held")) ++held; else if (w.startsWith("reply")) ++replyPending; else ++lostThen; }
                        a.count("part coord fast path short by delivery, unheard at the next round: requests held " + Math.min(held, 3) + (held >= 3 ? "+" : "") + ", replies pending " + Math.min(replyPending, 2) + (replyPending >= 2 ? "+" : "") + ", lost " + Math.min(lostThen, 1) + (lostThen >= 1 ? "+" : ""));
                    }
                    if (negBy != null && neg.equals("a slow vote"))
                    {
                        Long d = negBy.equals(px.flow.node) ? null : px.delivered.get(negBy);
                        a.count("part coord fast path lost to a slow vote, its request delivered by: " + (d == null ? "(self)" : cat(category, d)));
                    }
                    if (everFast >= fq)
                        for (String w : unheard) a.count("part coord fast path lost (achievable), elector unheard: " + w);
                }
            }
        }
    }

    private static String cat(Map<Long, String> category, long call)
    {
        String c = category.getOrDefault(call, "?");
        return c.length() > 32 ? c.substring(0, 32) : c;
    }

    private static boolean at(Map<Id, Long> calls, Id id, long end)
    {
        Long at = calls.get(id);
        return at != null && at <= end;
    }


    /** the replies the round's sender heard before its flow's next round (and itself, if a member of the shard) */
    private static Map<Id, Long> heard(Audit a, Round round, Shard shard)
    {
        long next = Long.MAX_VALUE;
        for (Round r : a.rounds)
            if (r.flow == round.flow && r != round && r.sentAt > round.sentAt && r.txn == round.txn) { next = Math.min(next, r.sentAt); }
        Map<Id, Long> h = new java.util.HashMap<>();
        for (Map.Entry<Id, Long> e : round.replyDelivered.entrySet())
            if (shard.contains(e.getKey()) && e.getValue() <= next) h.put(e.getKey(), e.getValue());
        if (round.flow.node != null && shard.contains(round.flow.node)) h.put(round.flow.node, round.sentAt);
        return h;
    }

    private static boolean conflicts(Audit a, int x, int y, Shard shard)
    {
        TxnId xi = a.context.txnId(x), yi = a.context.txnId(y);
        if (yi == null || !(xi.kind().witnesses(yi) || yi.kind().witnesses(xi))) return false;
        for (Shard s : a.context.shards(y))
            if (s.range.equals(shard.range)) return true;
        return false;
    }

    /** X's heard decision quorum: its Accept's at ballot 0 (a slow quorum heard), else its PreAccept's if a fast quorum of electors was heard; {quorum, "accept"|"fast", round} */
    private static Object[] decisionQuorum(Audit a, int x, TxnId xi, Round px, Shard shard)
    {
        String label = "T" + x;
        for (Round round : a.rounds)
        {
            if (!round.kind.equals("ACCEPT") || round.ballot != 0 || round.txn != null || round.flow.kind != Flow.Kind.COORD || !label.equals(round.flow.txn())) continue;
            Map<Id, Long> v = heard(a, round, shard);
            if (v.size() >= shard.slowQuorumSize) return new Object[] { v, "accept", round };
        }
        Map<Id, Long> f = heard(a, px, shard);
        int electors = 0;
        for (Id id : f.keySet()) if (shard.isInFastPath(id)) ++electors;
        return electors >= shard.fastQuorumSize(xi) ? new Object[] { f, "fast", px } : null;
    }

    /** the overlap of Q and the voters, beyond the minimum the shard's size forces (members of both, Q's after the vote) */
    private static int excessOf(Map<Id, Long> q, Map<Id, Long> f, Shard shard)
    {
        int qs = 0, common = 0;
        for (Id id : shard.nodes)
        {
            if (q.containsKey(id)) ++qs;
            if (q.containsKey(id) && f.containsKey(id) && f.get(id) <= q.get(id)) ++common;
        }
        return common - Math.max(0, qs + f.size() - shard.nodes.size());
    }
}
