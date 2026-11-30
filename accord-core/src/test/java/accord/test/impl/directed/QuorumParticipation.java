package accord.test.impl.directed;

import java.util.ArrayList;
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
