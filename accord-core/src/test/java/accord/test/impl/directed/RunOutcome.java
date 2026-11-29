/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package accord.test.impl.directed;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.local.Node;
import accord.primitives.Ballot;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.test.impl.directed.Plan.Vote;
import accord.test.impl.directed.ProtocolModel.Phase;

/**
 * An abstract description of a run's outcome in terms of protocol state: for each transaction, how its original
 * coordinator proceeded (the phases it sent at ballot zero, and whether it may have taken the fast path), how many
 * recoveries were attempted, and how it was decided; and for each pair of transactions on a shared key, the
 * relationship between their TxnId and executeAt, whether each was decided with the other as a dependency, and how
 * the recovery quorums of each intersect the fast path votes of the other.
 *
 * This is summarised as a {@link #signature} (for measuring the diversity of exploration) and as {@link #features}
 * (for guiding search).
 */
class RunOutcome
{
    /** the phases of the original coordinator we describe, and their codes */
    private static final Phase[] COORDINATOR_PHASES = { Phase.PRE_ACCEPT, Phase.ACCEPT, Phase.NOT_ACCEPT, Phase.COMMIT, Phase.READ, Phase.APPLY, Phase.COMMIT_INVALIDATE };
    private static final String COORDINATOR_PHASE_CODES = "PANCRXI";

    static class TxnOutcome
    {
        final Plan plan;
        /** the codes of the phases sent by the original coordinator */
        final String phases;
        final boolean fastChosen;
        final int recoveries;
        final @Nullable Timestamp executeAt;
        /** txnId, later, invalidated or undecided */
        final String decided;

        TxnOutcome(Plan plan, String phases, boolean fastChosen, int recoveries, @Nullable Timestamp executeAt, String decided)
        {
            this.plan = plan;
            this.phases = phases;
            this.fastChosen = fastChosen;
            this.recoveries = recoveries;
            this.executeAt = executeAt;
            this.decided = decided;
        }
    }

    static class PairOutcome
    {
        final int a, b;
        /** the order of the timestamps, e.g. "a<A<b<B" (lower case: txnId, upper case: executeAt, if different) */
        final String order;
        /** whether a was decided with b as a dependency, and vice versa */
        final boolean aDependsOnB, bDependsOnA;
        /** how the recovery quorums of each intersect the fast path votes and coordinator of the other (see {@link #quorumIntersections}) */
        final List<String> quorums;

        PairOutcome(int a, int b, String order, boolean aDependsOnB, boolean bDependsOnA, List<String> quorums)
        {
            this.a = a;
            this.b = b;
            this.order = order;
            this.aDependsOnB = aDependsOnB;
            this.bDependsOnA = bDependsOnA;
            this.quorums = quorums;
        }
    }

    final List<Plan> plans;
    /** by plan, or null if the plan's transaction was never issued */
    final List<TxnOutcome> txns = new ArrayList<>();
    final List<PairOutcome> pairs = new ArrayList<>();

    RunOutcome(List<Plan> plans, ProtocolModel model, ChosenValues chosen, Iterable<Node> nodes)
    {
        this.plans = plans;
        Map<TxnId, Timestamp> executeAts = new HashMap<>();
        for (Plan plan : plans)
        {
            if (plan.txnId == null)
            {
                txns.add(null);
                continue;
            }

            TxnId txnId = plan.txnId;
            ProtocolModel.TxnState state = model.get(txnId);
            StringBuilder phases = new StringBuilder();
            if (state != null)
            {
                for (int i = 0 ; i < COORDINATOR_PHASES.length ; ++i)
                {
                    if (state.hasSentOriginal(COORDINATOR_PHASES[i]))
                        phases.append(COORDINATOR_PHASE_CODES.charAt(i));
                }
            }
            boolean fastChosen = chosen.mayHaveTakenFastPath(txnId);
            int recoveries = state == null ? 0 : state.recoveryBallots();
            Timestamp executeAt = LocalCommands.decidedExecuteAt(nodes, txnId);
            if (executeAt != null) executeAts.put(txnId, executeAt);
            String decided = executeAt == null ? (LocalCommands.isInvalidated(nodes, txnId) ? "invalidated" : "undecided") : executeAt.equals(txnId) ? "txnId" : "later";
            txns.add(new TxnOutcome(plan, phases.toString(), fastChosen, recoveries, executeAt, decided));
        }

        for (int i = 0 ; i < plans.size() ; ++i)
        {
            for (int j = i + 1 ; j < plans.size() ; ++j)
            {
                Plan a = plans.get(i), b = plans.get(j);
                if (a.txnId == null || b.txnId == null || !a.sharesKey(b))
                    continue;

                List<Map.Entry<String, Timestamp>> order = new ArrayList<>();
                order.add(Map.entry("a", a.txnId));
                order.add(Map.entry("b", b.txnId));
                if (executeAts.containsKey(a.txnId) && !executeAts.get(a.txnId).equals(a.txnId)) order.add(Map.entry("A", executeAts.get(a.txnId)));
                if (executeAts.containsKey(b.txnId) && !executeAts.get(b.txnId).equals(b.txnId)) order.add(Map.entry("B", executeAts.get(b.txnId)));
                order.sort(Map.Entry.comparingByValue());
                StringBuilder sb = new StringBuilder();
                for (int k = 0 ; k < order.size() ; ++k)
                    sb.append(k == 0 ? "" : "<").append(order.get(k).getKey());
                List<String> quorums = new ArrayList<>();
                quorumIntersections(model, a.txnId, b.txnId, "a", "b", quorums);
                quorumIntersections(model, b.txnId, a.txnId, "b", "a", quorums);
                pairs.add(new PairOutcome(i, j, sb.toString(), LocalCommands.hasCommittedDep(nodes, a.txnId, b.txnId), LocalCommands.hasCommittedDep(nodes, b.txnId, a.txnId), quorums));
            }
        }
    }

    /**
     * Describe how each recovery quorum of {@code recovering} (the replicas whose BeginRecovery replies reached the
     * recovery coordinator, and the recovery coordinator itself) intersects the PreAccept fast path votes cast for
     * {@code other} (whether or not delivered), and whether it includes {@code other}'s coordinator. Small
     * intersections are where recovery's inference of a possible fast path (and of superseding rejections) is most
     * fragile, so these are rewarded by guided search whatever fault we look for.
     *
     * Adds features such as {@code rec(a)&fast(b)=1} (the size of the intersection, as 0, 1 or 2+) and
     * {@code rec(a)>coord(b)}, once for each distinct value over {@code recovering}'s recovery ballots.
     */
    private static void quorumIntersections(ProtocolModel model, TxnId recovering, TxnId other, String r, String o, List<String> into)
    {
        ProtocolModel.TxnState recoveringState = model.get(recovering), otherState = model.get(other);
        if (recoveringState == null || otherState == null)
            return;
        ProtocolModel.PhaseState preAccept = otherState.get(Ballot.ZERO, Phase.PRE_ACCEPT);
        for (Ballot ballot : recoveringState.ballots())
        {
            ProtocolModel.PhaseState begin = recoveringState.get(ballot, Phase.BEGIN_RECOVERY);
            if (ballot.equals(Ballot.ZERO) || begin == null || begin.ok.isEmpty())
                continue;
            TreeSet<Node.Id> quorum = new TreeSet<>(begin.ok);
            quorum.add(ballot.node);
            int fast = 0;
            if (preAccept != null)
            {
                for (Node.Id id : preAccept.sentFastVotes)
                    if (quorum.contains(id)) ++fast;
            }
            add(into, "rec(" + r + ")&fast(" + o + ")=" + (fast >= 2 ? "2+" : Integer.toString(fast)));
            if (quorum.contains(other.node))
                add(into, "rec(" + r + ")>coord(" + o + ")");
        }
    }

    private static void add(List<String> into, String feature)
    {
        if (!into.contains(feature))
            into.add(feature);
    }

    /**
     * @return a description of the outcome, including some properties of each plan (e.g. its votes)
     */
    String signature()
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0 ; i < plans.size() ; ++i)
        {
            Plan plan = plans.get(i);
            if (sb.length() > 0) sb.append(" | ");
            sb.append('T').append(plan.op);
            TxnOutcome txn = txns.get(i);
            if (txn == null) { sb.append(":unsubmitted"); continue; }
            sb.append(plan.isWrite ? 'W' : 'R');
            if (plan.txnId.hasPrivilegedCoordinator()) sb.append("(priv)");
            int bumps = 0, rejects = 0;
            for (Vote vote : plan.votes.values())
            {
                if (vote == Vote.REJECT) ++rejects;
                else if (vote != Vote.ACCEPT) ++bumps;
            }
            if (bumps + rejects > 0) sb.append(" votes:").append(bumps).append('b').append(rejects).append('r');
            sb.append(" coord:").append(txn.phases);
            if (txn.fastChosen) sb.append(" fast-chosen");
            if (txn.recoveries > 0) sb.append(" recoveries:").append(Math.min(txn.recoveries, 3));
            sb.append(" decided:").append(txn.decided);
            sb.append(" result:").append(plan.result);
        }
        for (PairOutcome pair : pairs)
        {
            sb.append(" | T").append(pair.a).append("~T").append(pair.b).append(':').append(pair.order);
            sb.append(pair.aDependsOnB ? " a>b" : "").append(pair.bDependsOnA ? " b>a" : "");
        }
        return sb.toString();
    }

    /**
     * The features of a run, for guiding search: the protocol branches taken ({@code branches}, see
     * {@link accord.api.BranchEventListener}); the relative order of events of different transactions; and the outcome
     * of each transaction and pair of transactions. Each is mapped to the decision at which it was first observed
     * (or {@code end}, for outcomes).
     *
     * @param branches the decision at which each branch (prefixed with its transaction's label) was first taken
     * @param events the decision at which each other event (prefixed with its transaction's label) first occurred
     */
    Map<String, Long> features(Map<String, Long> branches, Map<String, Long> events, long end)
    {
        Map<String, Long> features = new LinkedHashMap<>(branches);

        // the relative order of the events of different transactions (prefixed with '<', so that they are not
        // themselves combined in conjunctions); simultaneous events are unordered
        Map<String, Long> timed = new HashMap<>(events);
        timed.putAll(features);
        timed.values().removeIf(at -> at >= end); // outcomes are observed at the end, so their order is uninformative
        List<Map.Entry<String, Long>> sorted = new ArrayList<>(timed.entrySet());
        sorted.sort(Map.Entry.comparingByValue());
        for (int i = 0 ; i < sorted.size() ; ++i)
        {
            String a = sorted.get(i).getKey();
            for (int j = i + 1 ; j < sorted.size() ; ++j)
            {
                String b = sorted.get(j).getKey();
                if (sorted.get(j).getValue().equals(sorted.get(i).getValue()) || a.regionMatches(0, b, 0, a.indexOf(':') + 1))
                    continue;
                features.putIfAbsent("<" + a + " < " + b, sorted.get(j).getValue());
            }
        }

        for (TxnOutcome txn : txns)
        {
            if (txn == null)
                continue;
            String label = "T" + txn.plan.op + ':';
            features.putIfAbsent(label + "coord:" + txn.phases, end);
            if (txn.fastChosen) features.putIfAbsent(label + "fast-chosen", end);
            features.putIfAbsent(label + "recoveries:" + Math.min(txn.recoveries, 3), end);
            features.putIfAbsent(label + "decided:" + txn.decided, end);
            features.putIfAbsent(label + "result:" + txn.plan.result, end);
            // only in runs with several epochs (see EpochChanges), so that single epoch runs' features are unchanged
            if (txn.plan.txnId.epoch() > 1)
                features.putIfAbsent(label + "epoch:" + txn.plan.txnId.epoch(), end);
            if (txn.executeAt != null && txn.executeAt.epoch() > txn.plan.txnId.epoch())
                features.putIfAbsent(label + "executes-in-later-epoch", end);
        }
        for (PairOutcome pair : pairs)
        {
            String label = "T" + pair.a + "~T" + pair.b + ':';
            features.putIfAbsent(label + pair.order, end);
            if (pair.aDependsOnB) features.putIfAbsent(label + "a>b", end);
            if (pair.bDependsOnA) features.putIfAbsent(label + "b>a", end);
            for (String quorum : pair.quorums)
                features.putIfAbsent(label + quorum, end);
        }
        return features;
    }
}
