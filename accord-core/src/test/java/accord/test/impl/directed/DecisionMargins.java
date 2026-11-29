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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;

/**
 * The support of each protocol decision a run takes, and its margins: how far that support is above what the protocol's
 * correctness arguments need (plans/tracks/D-literature.md, section 6). A diagnosis and a yardstick, never steering: it
 * only observes messages (after {@link ProtocolModel}, which it consults), so registering it changes nothing.
 *
 * A <em>round</em> is one phase of one transaction at one ballot, sent by one node (its coordinator: the original
 * coordinator at ballot zero, else the recovery's). Its <em>decision</em> is taken when that node next sends a request of
 * the same transaction for another (ballot, phase): e.g. a PreAccept round's Accept or Commit, a BeginRecovery round's
 * Accept, NotAccept, Commit or await. Its <em>support</em> is the ok replies delivered to the node before then, plus the
 * node itself if it is a replica (it processes its own request locally, unseen by the network: assumed ok, and for
 * PreAccept a fast vote if it is in the electorate). Per shard of the transaction, the margins are:
 *  - {@code q}: support minus the round's quorum (slow quorum; for BeginRecovery/BeginInvalidation the recovery quorum);
 *  - {@code fast} (PreAccept at ballot zero): fast votes in the support minus the fast quorum for the TxnId;
 *  - {@code saw(o)}, {@code acc(o)}, {@code com(o)}: for each other transaction o, the support replicas that had
 *    received (or sent) some round of o, an Accept of o, or a Commit, Read or Apply of o, before this round's request
 *    reached them (witnesses of o); and {@code sawx(o)}: witnesses minus the least intersection the sizes force
 *    ({@code max(0, |nodes that had seen o by the decision| + |support| - rf)}), i.e. how far above the minimal
 *    intersection the decision's knowledge of o was;
 *  - for a recovery's BeginRecovery or BeginInvalidation: {@code ownfast}, the support replicas that cast a fast vote for
 *    the transaction at ballot zero (its coordinator counted as one), {@code ownfastx} its excess over the least
 *    intersection, and {@code ownacc}, those that had received an Accept of the transaction before the round's request.
 * With several shards, each quantity is the least over the shards. Approximations: a node's own processing is assumed
 * ok (and a fast vote); a round may be closed by a request that is not its decision (e.g. a coordinator beginning a
 * recovery of its own transaction): the next phase is kept in the decision so that this can be told apart.
 *
 * Reusable: {@link #decisions()} for the records, {@link #features(Function, ProtocolModel)} for the feature strings (with
 * the rounds still open) used by
 * {@link ActivationState} and {@code PrefixContrast} (enabled with {@code -Daccord.directed.activationState=true} or
 * {@code -Daccord.directed.margins=true}; see {@link Scenario}).
 */
public final class DecisionMargins implements DirectedNetwork.Listener
{
    /** whether to record decisions' margins in every run (they are always recorded with {@code activationState}) */
    static final boolean ENABLED = Boolean.getBoolean("accord.directed.margins");

    /** knowledge levels of a transaction at a node, from the requests it has received or sent */
    static final int NONE = 0, SAW = 1, ACCEPTED = 2, COMMITTED = 3;

    public static final class Decision
    {
        public final TxnId txnId;
        public final Ballot ballot;
        public final Phase phase;
        /** the phase whose first request closed the round, and its ballot */
        public final Phase next;
        public final Ballot nextBallot;
        public final Id coordinator;
        /** the simulation call at which it was taken */
        public final long call;
        /** the support (incl. the coordinator, if a replica of any shard), the margins as described in the class comment */
        public final TreeSet<Id> support;
        public final int q;
        /** {@link Integer#MIN_VALUE} if not a PreAccept at ballot zero */
        public final int fast;
        /** per other transaction: witnesses at each level (index by {@link #SAW} etc.), and {@code sawx} */
        public final Map<TxnId, int[]> witnesses;
        public final Map<TxnId, Integer> sawx;
        /** for recovery rounds, else {@link Integer#MIN_VALUE} */
        public final int ownFast, ownFastx, ownAcc;

        Decision(TxnId txnId, Ballot ballot, Phase phase, Phase next, Ballot nextBallot, Id coordinator, long call, TreeSet<Id> support,
                 int q, int fast, Map<TxnId, int[]> witnesses, Map<TxnId, Integer> sawx, int ownFast, int ownFastx, int ownAcc)
        {
            this.txnId = txnId;
            this.ballot = ballot;
            this.phase = phase;
            this.next = next;
            this.nextBallot = nextBallot;
            this.coordinator = coordinator;
            this.call = call;
            this.support = support;
            this.q = q;
            this.fast = fast;
            this.witnesses = witnesses;
            this.sawx = sawx;
            this.ownFast = ownFast;
            this.ownFastx = ownFastx;
            this.ownAcc = ownAcc;
        }

        public boolean isRecovery()
        {
            return !ballot.equals(Ballot.ZERO) && (phase == Phase.BEGIN_RECOVERY || phase == Phase.BEGIN_INVALIDATION);
        }

        /** the decision's kind for summaries: pa, acc (ballot zero), rec, racc (a recovery's Accept or NotAccept), other */
        public String kind()
        {
            return DecisionMargins.kind(ballot, phase);
        }

        @Override
        public String toString()
        {
            return txnId + "@" + ballot + ":" + phase + "->" + next + " support=" + support + " q=" + q + (fast == Integer.MIN_VALUE ? "" : " fast=" + fast)
                   + " sawx=" + sawx + (ownFast == Integer.MIN_VALUE ? "" : " ownfast=" + ownFast + " ownfastx=" + ownFastx + " ownacc=" + ownAcc);
        }
    }

    /** an open round: its state in the model, and what each replica knew when its request arrived */
    private static final class Round
    {
        final PhaseState state;
        final Id coordinator;
        final Map<Id, Map<TxnId, Integer>> knewAtArrival = new HashMap<>();

        Round(PhaseState state, Id coordinator)
        {
            this.state = state;
            this.coordinator = coordinator;
        }
    }

    private final ProtocolModel model;
    private final List<Plan> plans;
    private final LongSupplier calls;
    /** per node, per transaction, its knowledge level */
    private final Map<Id, Map<TxnId, Integer>> knows = new HashMap<>();
    /** per (coordinator, transaction), its open round */
    private final Map<Id, Map<TxnId, Round>> open = new HashMap<>();
    private final List<Decision> decisions = new ArrayList<>();

    DecisionMargins(ProtocolModel model, List<Plan> plans, LongSupplier calls)
    {
        this.model = model;
        this.plans = plans;
        this.calls = calls;
    }

    /** the decisions taken so far, in order */
    public List<Decision> decisions()
    {
        return Collections.unmodifiableList(decisions);
    }

    /** the phases whose replies a decision is taken on */
    static boolean opens(Phase phase)
    {
        switch (phase)
        {
            case PRE_ACCEPT: case ACCEPT: case NOT_ACCEPT: case BEGIN_RECOVERY: case BEGIN_INVALIDATION: return true;
            default: return false;
        }
    }

    static int level(Phase phase)
    {
        switch (phase)
        {
            case PRE_ACCEPT: case BEGIN_RECOVERY: case BEGIN_INVALIDATION: case NOT_ACCEPT: return SAW;
            case ACCEPT: return ACCEPTED;
            case COMMIT: case COMMIT_INVALIDATE: case READ: case APPLY: return COMMITTED;
            default: return NONE;
        }
    }

    private void learn(Id node, TxnId txnId, Phase phase)
    {
        int level = level(phase);
        if (level == NONE) return;
        knows.computeIfAbsent(node, ignore -> new HashMap<>()).merge(txnId, level, Math::max);
    }

    private Map<TxnId, Integer> snapshot(Id node)
    {
        Map<TxnId, Integer> k = knows.get(node);
        return k == null ? new HashMap<>() : new HashMap<>(k);
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient() || message.isReply() || !(message.message() instanceof Request))
            return;
        PhaseState state = model.stateOf(message);
        if (state == null)
            return;
        Id from = message.src();
        TxnId txnId = state.txnId;
        Map<TxnId, Round> rounds = open.computeIfAbsent(from, ignore -> new HashMap<>());
        Round round = rounds.get(txnId);
        if (round != null && round.state == state)
            return; // the same round's further requests
        // the node processes its own request locally: it knows what it sends
        learn(from, txnId, state.phase);
        if (round != null && (state.phase != Phase.OTHER || round.state.phase == Phase.BEGIN_RECOVERY))
        {
            decisions.add(decide(round, state.phase, state.ballot));
            rounds.remove(txnId);
        }
        if (opens(state.phase) && rounds.get(txnId) == null)
        {
            Round r = new Round(state, from);
            r.knewAtArrival.put(from, snapshot(from));
            rounds.put(txnId, r);
        }
    }

    @Override
    public void onDeliver(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient() || message.isReply())
            return;
        PhaseState state = model.stateOf(message);
        if (state == null)
            return;
        Id to = message.dst();
        Map<TxnId, Round> rounds = open.get(message.src());
        Round round = rounds == null ? null : rounds.get(state.txnId);
        if (round != null && round.state == state && !round.knewAtArrival.containsKey(to))
            round.knewAtArrival.put(to, snapshot(to));
        learn(to, state.txnId, state.phase);
    }

    private @Nullable Plan planOf(TxnId txnId)
    {
        for (Plan plan : plans)
            if (txnId.equals(plan.txnId)) return plan;
        return null;
    }

    private Decision decide(Round round, Phase next, Ballot nextBallot)
    {
        PhaseState state = round.state;
        TxnId txnId = state.txnId;
        Plan plan = planOf(txnId);
        List<Shard> shards = plan == null || plan.shards == null ? List.of() : plan.shards;
        boolean recovery = !state.ballot.equals(Ballot.ZERO) && (state.phase == Phase.BEGIN_RECOVERY || state.phase == Phase.BEGIN_INVALIDATION);

        TreeSet<Id> support = new TreeSet<>(state.ok);
        boolean selfReplica = false;
        for (Shard shard : shards) selfReplica |= shard.contains(round.coordinator);
        if (selfReplica) support.add(round.coordinator);

        int q = Integer.MAX_VALUE, fast = Integer.MAX_VALUE, ownFast = Integer.MAX_VALUE, ownFastx = Integer.MAX_VALUE, ownAcc = Integer.MAX_VALUE;
        Map<TxnId, int[]> witnesses = new HashMap<>();
        Map<TxnId, Integer> sawx = new HashMap<>();
        PhaseState preAccept = recovery && model.get(txnId) != null ? model.get(txnId).get(Ballot.ZERO, Phase.PRE_ACCEPT) : null;
        for (Shard shard : shards)
        {
            int n = 0;
            for (Id id : support) if (shard.contains(id)) ++n;
            int quorum = recovery ? shard.recoveryQuorumSize : shard.slowQuorumSize;
            q = Math.min(q, n - quorum);
            if (state.phase == Phase.PRE_ACCEPT && state.ballot.equals(Ballot.ZERO))
            {
                int votes = 0;
                for (Id id : state.fastVotes) if (shard.contains(id) && shard.isInFastPath(id)) ++votes;
                if (shard.contains(round.coordinator) && shard.isInFastPath(round.coordinator)) ++votes;
                fast = Math.min(fast, votes - shard.fastQuorumSize(txnId));
            }
            for (Plan other : plans)
            {
                if (other.txnId == null || other.txnId.equals(txnId)) continue;
                int[] w = witnesses.computeIfAbsent(other.txnId, ignore -> new int[] { 0, Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE });
                int[] here = new int[4];
                for (Id id : support)
                {
                    if (!shard.contains(id)) continue;
                    Map<TxnId, Integer> knew = round.knewAtArrival.get(id);
                    int level = knew == null ? NONE : knew.getOrDefault(other.txnId, NONE);
                    for (int l = SAW ; l <= level ; ++l) ++here[l];
                }
                for (int l = SAW ; l <= COMMITTED ; ++l) w[l] = Math.min(w[l], here[l]);
                int footprint = 0;
                for (Id id : shard.nodes)
                {
                    Map<TxnId, Integer> k = knows.get(id);
                    if (k != null && k.getOrDefault(other.txnId, NONE) >= SAW) ++footprint;
                }
                int least = Math.max(0, footprint + n - shard.rf);
                sawx.merge(other.txnId, here[SAW] - least, Math::min);
            }
            if (recovery)
            {
                TreeSet<Id> voters = new TreeSet<>();
                if (preAccept != null) voters.addAll(preAccept.sentFastVotes);
                if (shard.contains(txnId.node) && shard.isInFastPath(txnId.node)) voters.add(txnId.node);
                int nv = 0, inSupport = 0, accepted = 0;
                for (Id id : voters) if (shard.contains(id)) { ++nv; if (support.contains(id)) ++inSupport; }
                for (Id id : support)
                {
                    if (!shard.contains(id)) continue;
                    Map<TxnId, Integer> knew = round.knewAtArrival.get(id);
                    if (knew != null && knew.getOrDefault(txnId, NONE) >= ACCEPTED) ++accepted;
                }
                ownFast = Math.min(ownFast, inSupport);
                ownFastx = Math.min(ownFastx, inSupport - Math.max(0, nv + n - shard.rf));
                ownAcc = Math.min(ownAcc, accepted);
            }
        }
        for (int[] w : witnesses.values())
            for (int l = SAW ; l <= COMMITTED ; ++l) if (w[l] == Integer.MAX_VALUE) w[l] = 0;
        return new Decision(txnId, state.ballot, state.phase, next, nextBallot, round.coordinator, calls.getAsLong(), support,
                            shards.isEmpty() ? 0 : q,
                            fast == Integer.MAX_VALUE ? Integer.MIN_VALUE : fast,
                            witnesses, sawx,
                            recovery ? ownFast : Integer.MIN_VALUE, recovery ? ownFastx : Integer.MIN_VALUE, recovery ? ownAcc : Integer.MIN_VALUE);
    }

    /**
     * The decisions' features ({@link #features(List, Function, ProtocolModel)}), and those of the rounds still open (not
     * decided: in flight, or abandoned by a coordinator that crashed or was preempted): {@code o:<txn>.<ballot>:<PHASE>}
     * {@code open} (its presence), {@code reached=<count>} (replicas reached without failure, the coordinator included if a replica: the least over
     * the transaction's shards) and {@code reachx=<margin>} (reached minus the round's quorum: below 0, a coordination that
     * reached only a minority); and {@code M:open-<kind> reachx=<margin>} summaries.
     */
    public Set<String> features(Function<TxnId, String> label, @Nullable ProtocolModel model)
    {
        Set<String> features = features(decisions, label, model);
        Map<TxnId, List<Ballot>> ballots = ballots(decisions, model);
        for (Map<TxnId, Round> rounds : open.values())
        {
            for (Round round : rounds.values())
            {
                PhaseState state = round.state;
                String l = label.apply(state.txnId);
                Plan plan = planOf(state.txnId);
                if (l == null || plan == null || plan.shards == null || plan.shards.isEmpty()) continue;
                boolean recovery = !state.ballot.equals(Ballot.ZERO) && (state.phase == Phase.BEGIN_RECOVERY || state.phase == Phase.BEGIN_INVALIDATION);
                int reached = Integer.MAX_VALUE, reachx = Integer.MAX_VALUE;
                for (Shard shard : plan.shards)
                {
                    int n = state.reached(shard);
                    reached = Math.min(reached, n);
                    reachx = Math.min(reachx, n - (recovery ? shard.recoveryQuorumSize : shard.slowQuorumSize));
                }
                String p = "o:" + l + "." + ballotLabel(ballots, state.txnId, state.ballot) + ":" + state.phase;
                features.add(p + " open");
                features.add(p + " reached=" + count(reached));
                features.add(p + " reachx=" + margin(reachx));
                features.add("M:open-" + kind(state.ballot, state.phase) + " reachx=" + margin(reachx));
            }
        }
        return features;
    }

    /** a margin, bucketed: {@code <0}, {@code 0}, {@code 1}, {@code 2+} */
    static String margin(int m)
    {
        return m < 0 ? "<0" : m >= 2 ? "2+" : Integer.toString(m);
    }

    /** a count, bucketed: 0, 1, 2, 3+ */
    static String count(int c)
    {
        return c >= 3 ? "3+" : Integer.toString(c);
    }

    /**
     * The decisions' margins as features, with transactions labelled by {@code label} (e.g. TE, TL) and ballots by their
     * order (b0; r1, r2, ...: recovery ballots of the transaction by order):
     *  - per decision ({@code m:<txn>.<ballot>:<PHASE>->}{@code <NEXT>}, and also without {@code ->NEXT}): {@code decided} (its presence), {@code q=}, {@code fast=}, {@code saw(o)=},
     *    {@code acc(o)=}, {@code com(o)=}, {@code sawx(o)=}, {@code ownfast=}, {@code ownfastx=}, {@code ownacc=};
     *  - summaries over decisions of a kind ({@code M:<kind> <quantity>=<bucket>}: some decision of that kind had it),
     *    with other transactions unnamed ({@code sawx=}), and {@code M:<kind> any<=0} / {@code any<=1}: some margin
     *    ({@code sawx} or {@code ownfastx}: the knowledge margins; not {@code q} or {@code fast}, which a coordinator
     *    meets exactly by design, as it proceeds once it has enough replies) of such a decision was at most 0 / 1;
     *  - {@code M:decisions=<count>} per kind.
     */
    public static Set<String> features(List<Decision> decisions, Function<TxnId, String> label, @Nullable ProtocolModel model)
    {
        Set<String> features = new TreeSet<>();
        Map<TxnId, List<Ballot>> ballots = ballots(decisions, model);
        Map<String, Integer> perKind = new HashMap<>();
        for (Decision d : decisions)
        {
            String l = label.apply(d.txnId);
            if (l == null) continue;
            String b = ballotLabel(ballots, d.txnId, d.ballot);
            String nb = d.nextBallot.equals(d.ballot) ? "" : ballotLabel(ballots, d.txnId, d.nextBallot) + ":";
            String p = "m:" + l + "." + b + ":" + d.phase + "->" + nb + d.next;
            String pAny = "m:" + l + "." + b + ":" + d.phase;
            String kind = d.kind();
            perKind.merge(kind, 1, Integer::sum);
            String s = "M:" + kind + " ";
            int least = Integer.MAX_VALUE;
            add(features, p, pAny, " decided");
            add(features, p, pAny, " q=" + margin(d.q));
            features.add(s + "q=" + margin(d.q));
            if (d.fast != Integer.MIN_VALUE)
            {
                add(features, p, pAny, " fast=" + margin(d.fast));
                features.add(s + "fast=" + margin(d.fast));
            }
            for (Map.Entry<TxnId, int[]> e : d.witnesses.entrySet())
            {
                String o = label.apply(e.getKey());
                if (o == null) continue;
                int[] w = e.getValue();
                add(features, p, pAny, " saw(" + o + ")=" + count(w[SAW]));
                add(features, p, pAny, " acc(" + o + ")=" + count(w[ACCEPTED]));
                add(features, p, pAny, " com(" + o + ")=" + count(w[COMMITTED]));
                features.add(s + "saw=" + count(w[SAW]));
                int x = d.sawx.getOrDefault(e.getKey(), 0);
                add(features, p, pAny, " sawx(" + o + ")=" + margin(x));
                features.add(s + "sawx=" + margin(x));
                least = Math.min(least, x);
            }
            if (d.ownFast != Integer.MIN_VALUE)
            {
                add(features, p, pAny, " ownfast=" + count(d.ownFast));
                add(features, p, pAny, " ownfastx=" + margin(d.ownFastx));
                add(features, p, pAny, " ownacc=" + count(d.ownAcc));
                features.add(s + "ownfast=" + count(d.ownFast));
                features.add(s + "ownfastx=" + margin(d.ownFastx));
                features.add(s + "ownacc=" + count(d.ownAcc));
                least = Math.min(least, d.ownFastx);
            }
            if (least <= 0) features.add(s + "any<=0");
            if (least <= 1) features.add(s + "any<=1");
        }
        perKind.forEach((k, n) -> features.add("M:" + k + " decisions=" + count(n)));
        return features;
    }

    /** a decision's feature, with its outcome ({@code ->NEXT}) and without */
    private static void add(Set<String> features, String withNext, String withoutNext, String feature)
    {
        features.add(withNext + feature);
        features.add(withoutNext + feature);
    }

    /** recovery ballots by order: as the model has seen them (as ActivationState labels them), else as labelled */
    private static Map<TxnId, List<Ballot>> ballots(List<Decision> decisions, @Nullable ProtocolModel model)
    {
        Map<TxnId, List<Ballot>> ballots = new HashMap<>();
        if (model != null)
        {
            for (ProtocolModel.TxnState txn : model.txns.values())
            {
                List<Ballot> list = new ArrayList<>();
                for (Ballot b : txn.ballots()) if (!b.equals(Ballot.ZERO)) list.add(b);
                ballots.put(txn.txnId, list);
            }
        }
        return ballots;
    }

    static String kind(Ballot ballot, Phase phase)
    {
        boolean zero = ballot.equals(Ballot.ZERO);
        switch (phase)
        {
            case PRE_ACCEPT: return zero ? "pa" : "other";
            case ACCEPT: case NOT_ACCEPT: return zero ? "acc" : "racc";
            case BEGIN_RECOVERY: case BEGIN_INVALIDATION: return zero ? "other" : "rec";
            default: return "other";
        }
    }

    private static String ballotLabel(Map<TxnId, List<Ballot>> ballots, TxnId txnId, Ballot ballot)
    {
        if (ballot.equals(Ballot.ZERO)) return "b0";
        List<Ballot> seen = ballots.computeIfAbsent(txnId, ignore -> new ArrayList<>());
        int i = seen.indexOf(ballot);
        if (i < 0) { seen.add(ballot); seen.sort(Ballot::compareTo); i = seen.indexOf(ballot); }
        return "r" + (i + 1);
    }
}
