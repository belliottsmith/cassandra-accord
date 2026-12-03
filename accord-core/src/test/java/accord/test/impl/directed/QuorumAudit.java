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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.test.impl.directed.schedule.Flow;
import accord.test.impl.directed.schedule.Round;
import accord.test.impl.directed.schedule.ScheduleContext;
import accord.topology.Shard;

/**
 * Measurement only (Track R, plans/tracks/R-review.md): which relations among the quorums of a run's rounds the
 * schedule director actually enacts, read from the run's rounds (who received which request, and who replied, when),
 * not from the schedule's genes. For each recovery (or invalidation) of a transaction X, its quorum Q is the replicas
 * whose BeginRecovery (BeginInvalidation) replies reached it before its next round (plus its own node, a replica:
 * it answers itself locally). Per shard S of X, against Q:
 *  - F: the replicas that voted in X's original PreAccept (replied to it, at any time; plus X's coordinator, which
 *    votes locally), and Q's members that had voted before they answered the recovery. "excess" is the number of
 *    common nodes above the least the sizes allow (max(0, |Q|+|F|-|S|)): 0 is the boundary the proofs reason about;
 *  - A: for each Accept round of X at a lower ballot whose acceptors form a slow quorum, likewise;
 *  - the decision frontier: Q's members that had received a Commit/Stable/Apply of X before answering, given that
 *    some such round was sent before the recovery began (none, some = straddling, all);
 *  - whether X's coordinator, or another transaction's coordinator, is in Q.
 * Between two recoveries of X: |Q1 n Q2| excess. Between conflicting transactions X and Y (sharing a shard): their
 * PreAccept voters' intersection (excess, and whether the common nodes saw X's and Y's PreAccepts in the same order),
 * and X's recovery quorum against Y's voters. For transactions of several shards: whether a decision reached a slow
 * quorum in some of its shards but not in others (by the end of the run, and when a recovery began).
 *
 *   QuorumAudit -config control -runs 4000 [-arms "<options>|<options>"] [scenario options shared by all arms]
 */
public class QuorumAudit
{
    static final boolean DEBUG = Boolean.getBoolean("audit.debug");
    static final Set<String> DECISION = Set.of("COMMIT", "STABLE_THEN_READ", "APPLY", "APPLY_THEN_WAIT_UNTIL_APPLIED");

    public static void main(String[] args)
    {
        String config = "control";
        int runs = 4000;
        List<String> arms = new ArrayList<>(List.of(""));
        StringBuilder shared = new StringBuilder();
        int warmup = 0;
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-arms": arms = List.of(args[i + 1].split("\\|", -1)); break;
                case "-warmup": warmup = Integer.parseInt(args[i + 1]); break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        if (shared.toString().contains("-reseed "))
        {
            // (each genome run twice, with two seeds of the director's own choices: how often the run's quorums differ)
            String rest = shared.toString().replace("-reseed true", "");
            ScenarioOptions options = ScenarioOptions.fromArgs(rest + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule");
            Map<String, Integer> counts = new TreeMap<>();
            for (int i = 0 ; i < runs ; ++i)
            {
                Genome genome = Genome.random(0x1A7E0000L + i, options);
                List<Map<String, Set<Id>>> quorums = new ArrayList<>();
                for (long seed : new long[] { 0x5EED1L + i, 0x5EED2L + i })
                {
                    DirectedBurn.Result r = new DirectedBurn.Result();
                    r.hashDecisions = false;
                    r.scheduleDirectorSeed = seed;
                    FaultBench.outcome(genome, r);
                    Map<String, Set<Id>> q = new TreeMap<>();
                    if (r.parts != null && r.director != null)
                    {
                        Audit audit = new Audit(r.parts.rounds, r.parts.flows, r.director.context(), new TreeMap<>());
                        for (Flow flow : r.parts.flows)
                        {
                            int op = Audit.opOf(flow.txn());
                            if (op < 0 || flow.ballot() == 0 || r.director.context().shards(op).isEmpty()) continue;
                            Map<Id, Long> quorum = audit.quorum(flow, r.director.context().shards(op));
                            if (quorum != null) q.put("recovery " + flow.label(Integer.MAX_VALUE), quorum.keySet());
                        }
                        for (Round round : r.parts.rounds)
                        {
                            if (!round.kind.equals("PRE_ACCEPT") || round.flow.kind != Flow.Kind.COORD || round.ballot != 0 || round.txn != null) continue;
                            // the coordinator's decision quorum: the repliers heard before its next round
                            long next = Long.MAX_VALUE;
                            for (Round later : r.parts.rounds)
                                if (later.flow == round.flow && later.sentAt > round.sentAt) { next = later.sentAt; break; }
                            Set<Id> heard = new java.util.TreeSet<>();
                            for (Map.Entry<Id, Long> e : round.replyDelivered.entrySet()) if (e.getValue() <= next) heard.add(e.getKey());
                            q.put("coordinator " + round.flow.txn(), heard);
                        }
                    }
                    quorums.add(q);
                }
                for (Map.Entry<String, Set<Id>> e : quorums.get(0).entrySet())
                {
                    Set<Id> other = quorums.get(1).get(e.getKey());
                    String what = e.getKey().startsWith("recovery") ? "recovery Q" : "coordinator's PreAccept quorum";
                    counts.merge(what + (other == null ? ": absent in the other run" : other.equals(e.getValue()) ? ": same" : ": differs"), 1, Integer::sum);
                }
            }
            System.out.printf("%nQUORUM-AUDIT reseed %s: %d genomes x 2 director seeds%n", config, runs);
            for (Map.Entry<String, Integer> e : counts.entrySet())
                System.out.printf("  %8d  %s%n", e.getValue(), e.getKey());
            return;
        }
        warmUp(shared.toString(), cfg, arms, warmup);
        for (String arm : arms)
        {
            ScenarioOptions options = ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule " + arm);
            Map<String, Integer> counts = new TreeMap<>(), runsWith = new TreeMap<>();
            long cpu = 0;
            long[] branchesBefore = Coverage.BRANCHES.clone();
            for (int i = 0 ; i < runs ; ++i)
            {
                Genome genome = Genome.random(0x1A7E0000L + i, options);
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                FaultBench.outcome(genome, r);
                cpu += r.cpuNanos;
                if (r.parts == null || r.director == null) continue;
                Map<String, Integer> run = new TreeMap<>();
                Audit audit = new Audit(r.parts.rounds, r.parts.flows, r.director.context(), run);
                audit.crashedAt = r.director::coordinatorCrashedAt;
                audit.decisions = r.parts.decisions;
                if (r.director instanceof accord.test.impl.directed.schedule.RoundEngine) audit.injections = ((accord.test.impl.directed.schedule.RoundEngine) r.director).injections;
                audit.audit();
                // (whether a plan's inverted TxnId order gene took effect: Scenario.uniqueTimesPolicy gives it 10 below the
                //  previous TxnId only if that is still at or above the node's clock, else the natural order)
                for (int op = 1 ; op < genome.plans.size() ; ++op)
                {
                    TxnId a = r.director.context().txnId(op - 1), b = r.director.context().txnId(op);
                    if (a == null || b == null) continue;
                    boolean inverted = genome.plans.get(op).txnIdOrder == Plan.TxnIdOrder.INVERTED;
                    run.merge("txnid order gene " + (inverted ? "INVERTED" : "INCREASING") + ": " + (b.compareTo(a) < 0 ? "below the previous" : "above the previous"), 1, Integer::sum);
                }
                for (Map.Entry<String, Integer> e : run.entrySet())
                {
                    counts.merge(e.getKey(), e.getValue(), Integer::sum);
                    runsWith.merge(e.getKey(), 1, Integer::sum);
                }
            }
            System.out.printf("%nQUORUM-AUDIT %s [%s]: %d runs, %.1f runs/s%n", config, arm.trim(), runs, runs / (cpu / 1e9));
            for (Map.Entry<String, Integer> e : counts.entrySet())
                System.out.printf("  %8d  in %5.1f%% of runs  %s%n", e.getValue(), 100.0 * runsWith.get(e.getKey()) / runs, e.getKey());
            // the recoveries' actual fast-path inference (plans/tracks/R-interleaving.md, section 9): the protocol's own branch
            // events, so that the deliveries-based state above can be checked against the implementation's rule
            StringBuilder branches = new StringBuilder("  branches (recovery decision):");
            for (accord.api.BranchEventListener.Branch b : accord.api.BranchEventListener.Branch.values())
            {
                String name = b.name();
                if (!(name.startsWith("RECOVER_REJECT_") || name.equals("RECOVER_INFERRED_FAST_PATH") || name.equals("RECOVER_PROPOSE_TXNID")
                      || name.equals("RECOVER_COORD_REJECT_NOT_ELECTOR") || name.equals("RECOVER_RELIES_ON_COORD_VOTE") || name.startsWith("RECOVER_FOUND_")
                      || name.startsWith("RECOVER_AWAITED_") || name.equals("RECOVER_AWAIT_SIMPLE") || name.equals("RECOVER_AWAIT_COORD_REJECTS")
                      || (Boolean.getBoolean("r.replyBranches") && (name.startsWith("RECOVER_REPLY_") || name.startsWith("RECOVER_AWAIT_REPLY_")))))
                    continue;
                branches.append(' ').append(name).append('=').append(Coverage.BRANCHES[b.ordinal()] - branchesBefore[b.ordinal()]);
            }
            System.out.println(branches);
        }
    }

    static final class Audit
    {
        final List<Round> rounds;
        final List<Flow> flows;
        final ScheduleContext context;
        final Map<String, Integer> out;
        /** per recovery flow, its quorum (and the reply time of each member), once computed */
        final Map<Flow, Map<Id, Long>> quorums = new HashMap<>();

        /** op's original coordinator's crash call, or -1 (measurement; none if not set) */
        java.util.function.IntToLongFunction crashedAt = op -> -1;
        /** (measurement) the run's decisions, if recorded (see {@link QuorumParticipation#quorumRace}) */
        @javax.annotation.Nullable List<accord.test.impl.directed.schedule.Rounds.DecisionRecord> decisions;
        /** the levels engine's MaxConflicts injections (node, timestamp), if any */
        List<Object[]> injections = java.util.Collections.emptyList();

        Audit(List<Round> rounds, List<Flow> flows, ScheduleContext context, Map<String, Integer> out)
        {
            this.rounds = rounds;
            this.flows = flows;
            this.context = context;
            this.out = out;
        }

        void count(String key)
        {
            out.merge(key, 1, Integer::sum);
        }

        static String txnOf(Round round)
        {
            return round.txn != null ? round.txn : round.flow.txn();
        }

        static int opOf(String label)
        {
            if (label == null || !label.startsWith("T")) return -1;
            try { return Integer.parseInt(label.substring(1)); }
            catch (NumberFormatException e) { return -1; }
        }

        /** @return the original coordinator's PreAccept round of the transaction, if any */
        Round preAccept(String txn)
        {
            for (Round round : rounds)
                if (round.kind.equals("PRE_ACCEPT") && round.ballot == 0 && round.txn == null && txn.equals(round.flow.txn()) && round.flow.kind == Flow.Kind.COORD)
                    return round;
            return null;
        }

        /** @return the voters of a round: its repliers, and its sender (locally), if a replica of the shard */
        static Map<Id, Long> voters(Round round, Shard shard)
        {
            Map<Id, Long> v = new HashMap<>();
            for (Map.Entry<Id, Long> e : round.replied.entrySet())
                if (shard.contains(e.getKey())) v.put(e.getKey(), e.getValue());
            if (round.flow.node != null && shard.contains(round.flow.node)) v.put(round.flow.node, round.sentAt);
            return v;
        }

        /** @return the call at which the node first knew of a decision round of the transaction (delivered, or sent by it), or -1 */
        long decisionKnownAt(String txn, Id node)
        {
            long at = -1;
            for (Round round : rounds)
            {
                if (!DECISION.contains(round.kind) || !txn.equals(txnOf(round))) continue;
                Long t = round.delivered.get(node);
                if (node.equals(round.flow.node)) t = t == null ? round.sentAt : Math.min(t, round.sentAt);
                if (t != null && (at < 0 || t < at)) at = t;
            }
            return at;
        }

        long firstDecisionSent(String txn)
        {
            long at = -1;
            for (Round round : rounds)
                if (DECISION.contains(round.kind) && txn.equals(txnOf(round)) && (at < 0 || round.sentAt < at)) at = round.sentAt;
            return at;
        }

        /** @return the recovery's quorum (node: the call it replied at), or null if it reached none in some shard */
        Map<Id, Long> quorum(Flow flow, List<Shard> shards)
        {
            if (quorums.containsKey(flow)) return quorums.get(flow);
            Round first = null;
            long next = Long.MAX_VALUE;
            for (Round round : rounds)
            {
                if (round.flow != flow || round.txn != null) continue;
                if (first == null && round.ballot == flow.ballot() && (round.kind.equals("BEGIN_RECOVER") || round.kind.equals("BEGIN_INVALIDATE"))) first = round;
                else if (first != null && round.sentAt > first.sentAt) { next = round.sentAt; break; }
            }
            Map<Id, Long> q = null;
            if (first != null)
            {
                q = new HashMap<>();
                for (Map.Entry<Id, Long> e : first.replyDelivered.entrySet())
                {
                    Long replied = first.replied.get(e.getKey());
                    if (e.getValue() <= next) q.put(e.getKey(), replied == null ? e.getValue() : replied);
                }
                if (flow.node != null) q.put(flow.node, first.sentAt);
                for (Shard shard : shards)
                {
                    int n = 0;
                    for (Id id : q.keySet()) if (shard.contains(id)) ++n;
                    if (n < shard.recoveryQuorumSize)
                    {
                        if (DEBUG) System.err.println("  q=" + q + " next=" + next + " replyDelivered=" + first.replyDelivered + " rqs=" + shard.recoveryQuorumSize + " nodes=" + shard.nodes);
                        q = null;
                        break;
                    }
                }
            }
            quorums.put(flow, q);
            return q;
        }

        /**
         * SUSPECT_FAST (plans/tracks/R-interleaving.md): the fewest fast votes among the shard's electors such that some
         * recovery quorum cannot rule out the fast path: a quorum of r replicas holding every voter, every non-elector,
         * and only then non-voting electors (each a reject) rejects at most e = |E| - fq, so k >= r - m - e (at least 1)
         */
        static int suspectFast(Shard shard, TxnId txnId)
        {
            int r = shard.recoveryQuorumSize, m = shard.notInFastPath.size(), e = shard.fastPathElectorateSize - shard.fastQuorumSize(txnId);
            return Math.max(1, r - m - e);
        }

        static String excess(int e)
        {
            return e < 0 ? "-" : e >= 2 ? "2+" : Integer.toString(e);
        }

        void audit()
        {
            int txnCount = context.txnCount();
            Map<Integer, List<Flow>> recoveriesOf = new HashMap<>();
            for (Flow flow : flows)
            {
                int op = opOf(flow.txn());
                if (flow.ballot() > 0 && op >= 0) recoveriesOf.computeIfAbsent(op, k -> new ArrayList<>()).add(flow);
            }
            for (int op = 0 ; op < txnCount ; ++op)
            {
                TxnId txnId = context.txnId(op);
                List<Shard> shards = context.shards(op);
                if (txnId == null || shards.isEmpty()) continue;
                String x = "T" + op;
                Round pa = preAccept(x);
                Id coordinator = context.coordinator(op);
                if (pa != null) coordinatorThresholds(pa, shards, txnId);
                if (shards.size() > 1) multiShard(x, shards);
                List<Flow> recs = recoveriesOf.getOrDefault(op, List.of());
                List<Map<Id, Long>> qs = new ArrayList<>();
                for (Flow rec : recs)
                {
                    String kind = rec.label(Integer.MAX_VALUE).contains("INV") ? "inv" : "rec";
                    Map<Id, Long> q = quorum(rec, shards);
                    if (q == null)
                    {
                        count(kind + ": no quorum");
                        if (DEBUG)
                        {
                            StringBuilder sb = new StringBuilder(rec.label(Integer.MAX_VALUE) + " b" + rec.ballot() + ":");
                            for (Round round : rounds) if (round.flow == rec) sb.append(' ').append(round.kindKey()).append("/b").append(round.ballot).append(" sent=").append(round.sent.size()).append(" rep=").append(round.replyDelivered.size());
                            System.err.println(sb);
                        }
                        continue;
                    }
                    qs.add(q);
                    count(kind + ": quorum");
                    recoveryRelations(kind, op, x, txnId, rec, q, pa, shards, coordinator);
                }
                for (int i = 0 ; i < qs.size() ; ++i)
                    for (int j = i + 1 ; j < qs.size() ; ++j)
                        for (Shard shard : shards)
                        {
                            int a = 0, b = 0, both = 0;
                            for (Id id : shard.nodes)
                            {
                                boolean inA = qs.get(i).containsKey(id), inB = qs.get(j).containsKey(id);
                                if (inA) ++a;
                                if (inB) ++b;
                                if (inA && inB) ++both;
                            }
                            count("rec x rec: |Q1nQ2| excess " + excess(both - Math.max(0, a + b - shard.nodes.size())));
                        }
                fetchSources(x);
                // conflicting transactions: each later one against this
                for (int other = op + 1 ; other < txnCount ; ++other)
                    crossTxn(op, other);
            }
            QuorumParticipation.audit(this);
            QuorumParticipation.stalls(this);
            QuorumParticipation.stallOutcomes(this);
            QuorumParticipation.quorumRace(this);
            QuorumParticipation.fastPath(this);
        }

        void recoveryRelations(String kind, int op, String x, TxnId txnId, Flow rec, Map<Id, Long> q, Round pa, List<Shard> shards, Id coordinator)
        {
            long begun = Long.MAX_VALUE;
            for (Long t : q.values()) begun = Math.min(begun, t);
            boolean coordReplica = false;
            for (Shard shard : shards) coordReplica |= shard.contains(coordinator);
            if (coordReplica) count(kind + ": coordinator " + (q.containsKey(coordinator) ? "in Q" : "not in Q") + (coordinator.equals(rec.node) ? " (recovers itself)" : ""));
            for (int other = 0 ; other < context.txnCount() ; ++other)
            {
                if (other == op || context.txnId(other) == null) continue;
                Id cy = context.coordinator(other);
                if (cy.equals(coordinator)) continue;
                boolean replica = false;
                for (Shard shard : shards) replica |= shard.contains(cy);
                if (replica) count(kind + ": other coordinator " + (q.containsKey(cy) ? "in Q" : "not in Q"));
            }
            long decisionSent = firstDecisionSent(x);
            boolean decided = decisionSent >= 0 && decisionSent < begun;
            String perShard = null;
            java.util.Set<String> fastStates = new java.util.TreeSet<>();
            for (Shard shard : shards)
            {
                // the fast path voters, and Q's members that had voted when they answered
                if (pa != null)
                {
                    Map<Id, Long> f = voters(pa, shard);
                    int qs = 0, fs = 0, common = 0, electorsF = 0, nonElectorsInQ = 0;
                    List<Id> commonNodes = new ArrayList<>();
                    for (Id id : shard.nodes)
                    {
                        boolean inQ = q.containsKey(id), inF = f.containsKey(id);
                        if (inQ) ++qs;
                        if (inF) ++fs;
                        if (inF && shard.isInFastPath(id)) ++electorsF;
                        if (inQ && !shard.isInFastPath(id)) ++nonElectorsInQ;
                        if (inQ && inF && f.get(id) <= q.get(id)) { ++common; commonNodes.add(id); }
                    }
                    boolean fastSized = electorsF >= shard.fastQuorumSize(txnId), all = fs == shard.nodes.size();
                    // the suspect state, by deliveries (plans/tracks/R-interleaving.md, SUSPECT_FAST): Q's electors that had
                    // voted when they replied count as fast votes, the others as rejects (vote values are not read)
                    int electorsQ = 0, votesQ = 0;
                    for (Id id : shard.nodes)
                    {
                        if (!q.containsKey(id) || !shard.isInFastPath(id)) continue;
                        ++electorsQ;
                        if (f.containsKey(id) && f.get(id) <= q.get(id)) ++votesQ;
                    }
                    int fq = shard.fastQuorumSize(txnId), slack = shard.fastPathElectorateSize - fq;
                    int suspectFast = suspectFast(shard, txnId);
                    boolean cannotExclude = electorsQ - votesQ <= slack, cannotConfirm = votesQ < fq;
                    fastStates.add(!cannotExclude ? "ruled out" : !cannotConfirm ? "confirmed" : "unknown");
                    count(kind + ": fast path by deliveries: " + (!cannotExclude ? "ruled out" : !cannotConfirm ? "confirmed" : "unknown (suspect)")
                          + (cannotExclude && cannotConfirm ? (fastSized ? ", a fast quorum voted" : ", no fast quorum voted") : "")
                          + (cannotExclude && cannotConfirm && votesQ == suspectFast ? ", at SUSPECT_FAST" : ""));
                    if (cannotExclude && cannotConfirm)
                    {
                        // hidden dissent: electors that a later conflicting transaction's PreAccept reached before X's (so X's
                        // vote there is not t0); more than the slack makes the fast path impossible in truth
                        int dissent = 0, dissentOutside = 0;
                        for (Id id : shard.nodes)
                        {
                            if (!shard.isInFastPath(id)) continue;
                            boolean yFirst = false;
                            for (int other = 0 ; other < context.txnCount() && !yFirst ; ++other)
                            {
                                TxnId yi = context.txnId(other);
                                if (other == op || yi == null || yi.compareTo(txnId) <= 0 || !(yi.kind().witnesses(txnId) || txnId.kind().witnesses(yi))) continue;
                                Round py = preAccept("T" + other);
                                if (py == null) continue;
                                Map<Id, Long> fy = voters(py, shard);
                                yFirst = fy.containsKey(id) && (!f.containsKey(id) || fy.get(id) < f.get(id));
                            }
                            if (yFirst) { ++dissent; if (!q.containsKey(id)) ++dissentOutside; }
                        }
                        if (dissent > slack)
                            count(kind + ": suspect, and the fast path impossible in truth (later conflict first at " + dissent + " electors, " + dissentOutside + " outside Q)");
                    }
                    int e = common - Math.max(0, qs + fs - shard.nodes.size());
                    count(kind + ": Q vs PreAccept voters" + (all ? " (all voted)" : fastSized ? " (a fast quorum, not all)" : " (fewer than a fast quorum)") + " excess " + excess(e));
                    if (fastSized && !all && e == 0)
                    {
                        boolean coord = commonNodes.contains(coordinator);
                        int nonElectors = 0;
                        for (Id id : commonNodes) if (!shard.isInFastPath(id)) ++nonElectors;
                        count(kind + ": Q vs fast voters at minimum: " + commonNodes.size() + " common" + (coord ? ", coordinator among them" : "")
                              + (nonElectors > 0 ? ", a non-elector among them" : "") + (nonElectorsInQ > 0 ? ", Q has a non-elector" : ""));
                    }
                }
                // slow quorums of accepted values at lower ballots
                for (Round round : rounds)
                {
                    if (!round.kind.equals("ACCEPT") || round.txn != null || !x.equals(round.flow.txn()) || round.ballot >= rec.ballot() || round.sentAt >= begun) continue;
                    Map<Id, Long> a = voters(round, shard);
                    if (a.size() < shard.slowQuorumSize) continue;
                    int qs = 0, common = 0;
                    for (Id id : shard.nodes)
                    {
                        if (q.containsKey(id)) ++qs;
                        if (q.containsKey(id) && a.containsKey(id) && a.get(id) <= q.get(id)) ++common;
                    }
                    count(kind + ": Q vs an Accept quorum (ballot " + (round.ballot == 0 ? "0" : "k") + ") excess " + excess(common - Math.max(0, qs + a.size() - shard.nodes.size())));
                }
                // the decision frontier
                if (decided)
                {
                    int know = 0, members = 0;
                    for (Id id : q.keySet())
                    {
                        if (!shard.contains(id)) continue;
                        ++members;
                        long at = decisionKnownAt(x, id);
                        if (at >= 0 && at <= q.get(id)) ++know;
                    }
                    String c = know == 0 ? "none know" : know == members ? "all know" : "straddles";
                    count(kind + ": begun after a decision was sent; Q " + c);
                    perShard = perShard == null ? c : perShard.equals(c) ? perShard : "mixed";
                }
            }
            // R-interleaving.md 9.2: recoveries whose shards are in different fast-path states (by deliveries)
            if (shards.size() > 1 && !fastStates.isEmpty())
                count(kind + ": multi-shard, fast-path state per shard: " + (fastStates.size() == 1 ? "same (" + fastStates.iterator().next() + ")" : "mixed " + fastStates));
            if (shards.size() > 1 && perShard != null)
                count(kind + ": multi-shard, decision frontier per shard: " + perShard);
            if (!decided)
                count(kind + ": begun before any decision was sent");
        }

        void crossTxn(int op, int other)
        {
            TxnId xi = context.txnId(op), yi = context.txnId(other);
            if (xi == null || yi == null || !(xi.kind().witnesses(yi) || yi.kind().witnesses(xi))) return;
            Round px = preAccept("T" + op), py = preAccept("T" + other);
            if (px == null || py == null) return;
            for (Shard shard : context.shards(op))
            {
                boolean shared = false;
                for (Shard s : context.shards(other)) shared |= s.range.equals(shard.range);
                if (!shared) continue;
                Map<Id, Long> fx = voters(px, shard), fy = voters(py, shard);
                int common = 0, xFirst = 0, yFirst = 0;
                Set<Id> commonNodes = new HashSet<>();
                for (Id id : fx.keySet())
                {
                    if (!fy.containsKey(id)) continue;
                    ++common;
                    commonNodes.add(id);
                    if (fx.get(id) < fy.get(id)) ++xFirst;
                    else ++yFirst;
                }
                int e = common - Math.max(0, fx.size() + fy.size() - shard.nodes.size());
                int partial = (fx.size() < shard.nodes.size() ? 1 : 0) + (fy.size() < shard.nodes.size() ? 1 : 0);
                count("txn x txn: PreAccept voters (" + (partial == 0 ? "both all" : partial == 1 ? "one partial" : "both partial") + ") excess " + excess(e) + (e == 0 && common == 1 ? ", 1 common" : ""));
                count("txn x txn: common voters saw them " + (common == 0 ? "(none)" : xFirst == 0 || yFirst == 0 ? "in one order" : "in both orders"));
                // (the order-diversity gap: whether the two PreAccepts' voting intervals overlap in time at all, and the order by it)
                if (common > 0)
                {
                    long xLo = Long.MAX_VALUE, xHi = Long.MIN_VALUE, yLo = Long.MAX_VALUE, yHi = Long.MIN_VALUE;
                    for (long t : fx.values()) { xLo = Math.min(xLo, t); xHi = Math.max(xHi, t); }
                    for (long t : fy.values()) { yLo = Math.min(yLo, t); yHi = Math.max(yHi, t); }
                    String span = xHi < yLo || yHi < xLo ? "disjoint" : "overlapping";
                    count("txn x txn: PreAccept vote intervals " + span + ", common voters saw them " + (xFirst == 0 || yFirst == 0 ? "in one order" : "in both orders"));
                    if (span.equals("overlapping"))
                    {
                        // (the order gap within overlapping pairs: by the number of common voters, and which went first where one order)
                        boolean xEarlier = px.sentAt <= py.sentAt;
                        String c = common == 1 ? "1" : common == 2 ? "2" : "3+";
                        String order = xFirst > 0 && yFirst > 0 ? "both orders" : (yFirst == 0) == xEarlier ? "one order, the earlier sent first" : "one order, the later sent first";
                        count("txn x txn: overlapping, " + c + " common: " + order);
                    }
                    if (span.equals("disjoint"))
                    {
                        // (whose voting ended first, and whether that transaction's original coordinator crashed)
                        int first = xHi < yLo ? op : other;
                        long c = crashedAt.applyAsLong(first);
                        Round pf = first == op ? px : py;
                        count("txn x txn: PreAccept vote intervals disjoint, the first's coordinator " + (c < 0 ? "not crashed" : c <= pf.sentAt ? "crashed at its PreAccept" : "crashed later"));
                    }
                }
                if (e == 0 && common == 1)
                {
                    Id id = commonNodes.iterator().next();
                    String role = id.equals(context.coordinator(op)) || id.equals(context.coordinator(other)) ? "a coordinator" : shard.isInFastPath(id) ? "an elector" : "a non-elector";
                    count("txn x txn: the single common voter is " + role);
                }
                // each transaction's recovery quorums against the other's voters
                for (Flow flow : flows)
                {
                    int r = opOf(flow.txn());
                    if (flow.ballot() == 0 || (r != op && r != other)) continue;
                    Map<Id, Long> q = quorums.get(flow);
                    if (q == null) continue;
                    Map<Id, Long> f = r == op ? fy : fx;
                    int qs = 0, both = 0;
                    for (Id id : shard.nodes)
                    {
                        if (q.containsKey(id)) ++qs;
                        if (q.containsKey(id) && f.containsKey(id)) ++both;
                    }
                    count("txn x txn: a recovery's Q vs the other's voters" + (f.size() == shard.nodes.size() ? " (all voted)" : " (partial)") + " excess " + excess(both - Math.max(0, qs + f.size() - shard.nodes.size())));
                }
            }
        }

        /** the replies a Waiting fetch of X heard, by whether their senders knew X's decision when they replied, given one was sent before */
        void fetchSources(String x)
        {
            long decisionSent = firstDecisionSent(x);
            for (Round round : rounds)
            {
                if (round.flow.kind != Flow.Kind.WAITING || !round.kind.equals("CHECK_STATUS") || !x.equals(txnOf(round)) || round.replyDelivered.isEmpty()) continue;
                if (decisionSent < 0 || decisionSent > round.sentAt) { count("fetch: CheckStatus before any decision was sent"); continue; }
                int know = 0, n = 0;
                for (Id id : round.replyDelivered.keySet())
                {
                    Long at = round.replied.get(id);
                    long k = decisionKnownAt(x, id);
                    ++n;
                    if (k >= 0 && at != null && k <= at) ++know;
                }
                count("fetch: CheckStatus after a decision was sent; repliers " + (know == 0 ? "none know" : know == n ? "all know" : "mixed"));
            }
        }

        /**
         * the coordinator's path and the thresholds it decided at (what small first cuts cost): its next round's kind
         * (Accept: slow or medium; a decision: fast), and per shard the voters heard before that round (or ever, if
         * none) against the slow quorum and the fast quorum among electors (exact, above, below)
         */
        /**
         * what blocked each fast vote an elector did not cast for X's PreAccept (a medium-flagged decision short of a slow
         * quorum of fast votes): a conflicting transaction's message delivered there first, a later TxnId (its PreAccept
         * sent before or after X's, or another of its rounds) or an earlier TxnId's Accept or decision (an executeAt that
         * may be above X's TxnId), or none recorded (the clock, or knowledge by another route)
         */
        void rejectSources(Round pa, Shard shard, TxnId txnId)
        {
            Map<Id, Long> f = voters(pa, shard);
            for (Id id : shard.nodes)
            {
                if (!shard.isInFastPath(id) || !Boolean.FALSE.equals(pa.fastVote.get(id))) continue;
                Long tx = f.get(id);
                if (tx == null) continue;
                String why = null;
                for (int other = 0 ; other < context.txnCount() ; ++other)
                {
                    TxnId yi = context.txnId(other);
                    if (yi == null || yi.equals(txnId) || !(yi.kind().witnesses(txnId) || txnId.kind().witnesses(yi))) continue;
                    boolean later = yi.compareTo(txnId) > 0;
                    String y = "T" + other;
                    Round py = preAccept(y);
                    if (later && py != null)
                    {
                        Long ty = voters(py, shard).get(id);
                        if (ty != null && ty < tx) { why = "later TxnId's PreAccept first, sent " + (py.sentAt < pa.sentAt ? "before" : "after") + " X's"; break; }
                    }
                    for (Round round : rounds)
                    {
                        if (!y.equals(txnOf(round)) || round == py) continue;
                        Long t = round.delivered.get(id);
                        if (t == null || t >= tx) continue;
                        String c = later ? "later TxnId's " + round.kind + " first" : round.kind.equals("PRE_ACCEPT") ? null : "earlier TxnId's " + round.kind + " first";
                        if (c != null && why == null) why = c;
                    }
                }
                if (why == null) why = noDeliverySource(pa, id, txnId, tx);
                count("coord medium reject: " + why);
            }
        }

        /**
         * a reject with no conflicting delivery first, by its source: a rejection (a REJECT vote gene, or expired: the
         * node's clock more than the agent's limit past the TxnId), a vote gene (BUMP, BUMP_FAR: Scenario.injectVotes),
         * a MaxConflicts injection by the levels engine at or above the TxnId, or none of these
         */
        String noDeliverySource(Round pa, Id id, TxnId txnId, long tx)
        {
            String p = "no conflicting delivery first: ";
            int x = -1;
            for (int op = 0 ; op < context.txnCount() ; ++op) if (txnId.equals(context.txnId(op))) x = op;
            String vote = x < 0 ? null : context.vote(x, id);
            if (Boolean.TRUE.equals(pa.rejectedVote.get(id)))
                return p + (vote != null && vote.contains("REJECT") ? "vote gene REJECT" : "rejected, expired by the clock");
            if (vote != null) return p + "vote gene " + vote;
            for (Object[] i : injections)
                if (i[0].equals(id) && ((accord.primitives.Timestamp) i[1]).compareTo(txnId) >= 0 && (Long) i[2] < tx) return p + "levels MaxConflicts injection";
            return p + "other (another route)";
        }

        void coordinatorThresholds(Round pa, List<Shard> shards, TxnId txnId)
        {
            Round next = null;
            for (Round round : rounds)
                if (round.flow == pa.flow && round.sentAt > pa.sentAt && round.ballot == 0 && (next == null || round.sentAt < next.sentAt)) next = round;
            count("coord path: " + (next == null ? "no next round" : next.kind.equals("ACCEPT") ? "Accept (slow or medium)" + (next.acceptKind == null ? "" : ", " + next.acceptKind) : DECISION.contains(next.kind) || next.kind.startsWith("STABLE") ? "decision (fast)" : "other " + next.kind));
            long by = next == null ? Long.MAX_VALUE : next.sentAt;
            for (Shard shard : shards)
            {
                int heard = 0, electors = 0;
                for (Map.Entry<Id, Long> e : voters(pa, shard).entrySet())
                {
                    if (e.getValue() > by) continue;
                    ++heard;
                    if (shard.isInFastPath(e.getKey())) ++electors;
                }
                int slow = Shard.slowQuorumSize(shard.nodes.size()), fast = shard.fastQuorumSize(txnId);
                count("coord PA heard vs slow quorum: " + (heard == slow ? "exact" : heard > slow ? "above" : "below"));
                count("coord PA electors heard vs fast quorum: " + (electors == fast ? "exact" : electors > fast ? "above" : "below"));
                // (the medium path's condition: electors whose fast-path votes the coordinator heard before deciding, against
                //  the slow quorum; the fast-path votes cast at all; the electorate's size; the medium-path flag)
                if (next != null && (next.kind.equals("ACCEPT") || DECISION.contains(next.kind) || next.kind.startsWith("STABLE")))
                {
                    String path = next.kind.equals("ACCEPT") ? String.valueOf(next.acceptKind) : "FAST";
                    int acceptsHeard = 0, rejectsHeard = 0, acceptsEver = 0, electorate = 0, heardReplies = 0;
                    for (Id id : shard.nodes)
                    {
                        if (!shard.isInFastPath(id)) continue;
                        ++electorate;
                        Boolean vote = pa.fastVote.get(id);
                        if (vote == null) continue;
                        if (vote) ++acceptsEver;
                        Long at = pa.replyDelivered.get(id);
                        boolean heardIt = at != null && at <= by;
                        if (heardIt && vote) ++acceptsHeard;
                        if (heardIt && !vote) ++rejectsHeard;
                    }
                    for (Id id : shard.nodes) { Long at = pa.replyDelivered.get(id); if (at != null && at <= by) ++heardReplies; }
                    String medium = !txnId.hasMediumPath() ? "no medium-path flag" : electorate < slow ? "electorate below slow quorum"
                                  : acceptsHeard >= slow ? "fast votes heard >= slow quorum" : acceptsEver >= slow ? "fast votes cast >= slow quorum, not heard" : "fast votes cast < slow quorum";
                    count("coord medium: " + path + ": " + medium);
                    if (medium.equals("fast votes cast < slow quorum"))
                    {
                        int voted = countVotes(pa, shard), missing = Math.max(0, slow - acceptsEver), silent = electorate - voted, higher = voted - acceptsEver;
                        count("coord medium: " + path + ", fast votes cast < slow quorum: short by " + missing + "; electors voting higher " + higher + ", electors never voting " + silent);
                        rejectSources(pa, shard, txnId);
                    }
                    count("coord medium: " + path + ": replies heard " + (heardReplies == slow ? "= slow quorum" : heardReplies > slow ? "> slow quorum" : "< slow quorum"));
                }
            }
        }

        int countVotes(Round pa, Shard shard)
        {
            int n = 0;
            for (Id id : shard.nodes) if (shard.isInFastPath(id) && pa.fastVote.containsKey(id)) ++n;
            return n;
        }

        void multiShard(String x, List<Shard> shards)
        {
            int reached = 0, some = 0;
            for (Shard shard : shards)
            {
                int know = 0;
                for (Id id : shard.nodes) if (decisionKnownAt(x, id) >= 0) ++know;
                if (know >= shard.slowQuorumSize) ++reached;
                if (know > 0) ++some;
            }
            if (some == 0) return;
            count("multi-shard: decision at the end reached a slow quorum in " + (reached == shards.size() ? "every shard" : reached == 0 ? "no shard" : "some shards, not others"));
        }
    }

    /**
     * Run {@code runs} genomes per arm (seeds apart from the measured ones), alternating the arms, and discard them:
     * so that the first measured arm does not run in a cold JVM (JIT), which biased runs/s and per-CPU-hour
     * comparisons towards later arms by about 16% (bench/A-gaps/g3-qarev-k1.txt)
     */
    static void warmUp(String shared, FaultBench.Config cfg, List<String> arms, int runs)
    {
        if (runs <= 0) return;
        List<ScenarioOptions> options = new java.util.ArrayList<>();
        for (String arm : arms)
            options.add(ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule " + (" " + arm + " ").replace(" mirror ", " ").trim()));
        for (int i = 0 ; i < runs ; ++i)
            for (ScenarioOptions o : options)
            {
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                FaultBench.outcome(Genome.random(0x3A7E0000L + i, o), r);
            }
    }
}
