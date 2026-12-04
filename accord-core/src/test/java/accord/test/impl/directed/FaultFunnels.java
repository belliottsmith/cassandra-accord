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
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

import accord.api.ProtocolModifiers.Faults;
import accord.burn.BurnTestBase;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.messages.Accept;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.ReadData;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;

/**
 * (Track BC, achievability funnels for the TUNED faults the schedule director does not detect; measurement only:
 * changes nothing in generated runs and draws nothing) Per fault, the steps of its harm route (derived from its
 * switch and reproducers: plans/tracks/B-rules.md, "Achievability funnels"), counted over fresh genomes of each arm
 * (seeds {@code seed + i}, the arms interleaved per seed as in {@link ActivationRates}). Each step is counted as a
 * chain (reached with every earlier step, for the same transaction or pair) and some as marginals. Observation is by
 * a network listener (local states read with {@link LocalCommands} before each send and delivery) and the fault's
 * activations.
 * <pre>
 * FaultFunnels -fault propose-no-mark-unstable|not-accept-precommitted|replica-execution|privileged-multi-key
 *              -arms "A=params|B=params" -runs N [-seed S] [-failures true] [-examples K] [shared ScenarioOptions args]
 * </pre>
 * {@code -examples K} prints up to K seeds per arm reaching the deepest chain step short of failure (or step
 * {@code -examples-depth D}, passing) for replay. {@code -schedule-files a,b,...} instead replays each schedule text on
 * genome {@code -seed} (first arm's options), printing its chain depth and outcome (for constructed schedules). The
 * schedule director is implied unless {@code -director} is given (e.g. {@code -director scenario} to check a probe on
 * a Scenario reproducer, whose genome is its seed).
 */
public final class FaultFunnels
{
    static
    {
        BurnTestBase.configure();
    }

    static boolean isClient(TxnId id)
    {
        return id != null && (id.kind() == Txn.Kind.Read || id.kind() == Txn.Kind.Write);
    }

    /** a per-run observer of one fault's route */
    abstract static class Probe implements DirectedNetwork.Listener
    {
        DirectedSimulation sim;
        Genome genome;
        final Set<TxnId> txns = new LinkedHashSet<>();
        /** the chain depth reached (the number of chain steps passed) */
        int depth;
        final Set<String> marginals = new LinkedHashSet<>();
        /** requests in flight, with their txnId */
        final Map<DirectedNetwork.InFlight, TxnId> inFlight = new IdentityHashMap<>();
        TxnId delivering;
        DirectedNetwork.InFlight deliveringMessage;
        boolean activated;

        void attach(DirectedSimulation sim, Genome genome)
        {
            this.sim = sim;
            this.genome = genome;
            sim.network().addListener(this);
        }

        Iterable<Node> nodes() { return sim.nodes().values(); }

        static Status statusAt(Node node, TxnId id)
        {
            Status best = Status.NotDefined;
            for (DelayedCommandStore store : LocalCommands.stores(node))
            {
                Command c = LocalCommands.get(store, id);
                if (c != null && c.saveStatus().status.compareTo(best) > 0) best = c.saveStatus().status;
            }
            return best;
        }

        static Command commandAt(Node node, TxnId id)
        {
            for (DelayedCommandStore store : LocalCommands.stores(node))
            {
                Command c = LocalCommands.get(store, id);
                if (c != null) return c;
            }
            return null;
        }

        boolean decided(TxnId id)
        {
            return LocalCommands.anyMatch(nodes(), id, c -> c.known().isExecuteAtKnown() || c.known().isInvalidated());
        }

        void reach(int step) { if (step > depth) depth = step; }
        void mark(String marginal) { marginals.add(marginal); }

        /** requests by (src, dst, messageId), so that a reply's transaction is known (replies carry the request's id) */
        final Map<String, TxnId> requestTxn = new HashMap<>();
        TxnId txnOf(DirectedNetwork.InFlight m)
        {
            return m.isReply() ? requestTxn.get(m.dst() + ">" + m.src() + "#" + m.messageId) : m.txnId();
        }

        @Override public void onSend(DirectedNetwork.InFlight m)
        {
            if (!m.isReply() && m.txnId() != null) requestTxn.put(m.src() + ">" + m.dst() + "#" + m.messageId, m.txnId());
            TxnId id = txnOf(m);
            if (isClient(id)) txns.add(id);
            if (!m.isReply() && isClient(id)) inFlight.put(m, id);
            poll();
            sent(m, id);
        }
        @Override public void onDeliver(DirectedNetwork.InFlight m)
        {
            // (polled while the message is still counted in flight: its delivery is the window's last instant)
            delivering = m.txnId();
            deliveringMessage = m;
            poll();
            inFlight.remove(m);
            delivered(m, m.txnId());
        }
        @Override public void onDrop(DirectedNetwork.InFlight m) { inFlight.remove(m); }

        void onActivated(Faults.Fault fault) { activated = true; activated(fault); }

        void sent(DirectedNetwork.InFlight m, TxnId id) {}
        void delivered(DirectedNetwork.InFlight m, TxnId id) {}
        void poll() {}
        void activated(Faults.Fault fault) {}
        /** compute the chain depth (failure steps excluded: added by the caller) */
        abstract void finish();
        /** the chain's steps before the failure steps */
        abstract String[] steps();
        /** (the round search) the run's score after {@link #finish}: its depth, plus fractions for sub-goals of the next step */
        double score() { return depth; }
        /** (the round search) the sub-goals {@link #score} counts, reached in this run */
        String subGoals() { return ""; }
    }

    /**
     * propose-no-mark-unstable (Propose.trackStable: deps < txnId first reported in an Accept round are not marked
     * UNSTABLE). Route (bench/BC-funnels/pnmu-F52.trace): a later L's Accept round (a recovery's, or a medium/slow
     * path) reports an earlier conflicting E that it had not proposed, while E is undecided; L commits with E as a
     * stable dep; a replica executes L without waiting for E; E is then decided before L (e.g. a recovery that cannot
     * exclude E's fast path proposes E at its TxnId); L's read missed E's write.
     */
    static final class ProposeNoMarkUnstable extends Probe
    {
        @Override String[] steps()
        {
            return new String[] { "conflicting pair E < L, E a write", "an Accept round of L sent", "activated (in L's round)",
                                  "E undecided at the activation", "a replica holds L Stable (or later) with deps lacking E",
                                  "E decided before L (final)" };
        }

        final Set<TxnId> acceptRound = new LinkedHashSet<>();
        final Set<List<TxnId>> activatedFor = new LinkedHashSet<>(), undecidedAtActivation = new LinkedHashSet<>(), executedBefore = new LinkedHashSet<>(), readBefore = new LinkedHashSet<>(), elided = new LinkedHashSet<>();

        /** conflicting pairs E < L (a write among them) */
        List<List<TxnId>> pairs()
        {
            List<List<TxnId>> pairs = new ArrayList<>();
            for (TxnId a : txns) for (TxnId b : txns)
                if (a.compareTo(b) < 0 && (a.kind() == Txn.Kind.Write || b.kind() == Txn.Kind.Write))
                    pairs.add(List.of(a, b));
            return pairs;
        }

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            if (m.message() instanceof Accept && isClient(id)) acceptRound.add(id);
            // a read served: a ReadOk with data, by its sender, while the earlier write is not applied there
            if (m.isReply() && m.message() instanceof ReadData.ReadOk && ((ReadData.ReadOk) m.message()).data != null && id != null)
            {
                Node from = sim.nodes().get(m.src());
                for (List<TxnId> p : undecidedAtActivation)
                    if (p.get(1).equals(id) && from != null && statusAt(from, p.get(0)).compareTo(Status.PreApplied) < 0)
                        readBefore.add(p);
            }
        }

        @Override void activated(Faults.Fault fault)
        {
            for (List<TxnId> p : pairs())
            {
                if (delivering != null && !delivering.equals(p.get(1))) continue;
                activatedFor.add(p);
                if (!decided(p.get(0))) undecidedAtActivation.add(p);
            }
        }

        @Override void poll()
        {
            for (List<TxnId> p : undecidedAtActivation)
            {
                if (elided.contains(p)) continue;
                for (Node node : nodes())
                    for (DelayedCommandStore store : LocalCommands.stores(node))
                    {
                        Command c = LocalCommands.get(store, p.get(1));
                        if (c != null && c.saveStatus().status.compareTo(Status.Stable) >= 0 && c.saveStatus().status.compareTo(Status.Applied) <= 0
                            && c.partialDeps() != null && !c.partialDeps().contains(p.get(0)))
                            elided.add(p);
                    }
            }
            for (List<TxnId> p : undecidedAtActivation)
            {
                if (executedBefore.contains(p) || p.get(1).kind() != Txn.Kind.Write) continue;
                for (Node node : nodes())
                {
                    Status l = statusAt(node, p.get(1)), e = statusAt(node, p.get(0));
                    if ((l == Status.PreApplied || l == Status.Applied) && e.compareTo(Status.PreApplied) < 0)
                    {
                        executedBefore.add(p);
                        break;
                    }
                }
            }
        }

        @Override void finish()
        {
            for (List<TxnId> p : pairs())
            {
                boolean eWrite = p.get(0).kind() == Txn.Kind.Write;
                Timestamp ee = LocalCommands.decidedExecuteAt(nodes(), p.get(0)), le = LocalCommands.decidedExecuteAt(nodes(), p.get(1));
                boolean eBefore = ee != null && le != null && !LocalCommands.isInvalidated(nodes(), p.get(0)) && ee.compareTo(le) < 0;
                boolean outOfOrder = executedBefore.contains(p) || readBefore.contains(p);
                if (!eWrite)
                {
                    if (activatedFor.contains(p)) mark("activated for a pair with E a read");
                    if (outOfOrder && eBefore) mark("E a read: L executed before E, E decided before L (not harm: the store rejects future reads)");
                    continue;
                }
                int d = 1;
                if (acceptRound.contains(p.get(1))) d = 2;
                if (d == 2 && activatedFor.contains(p)) d = 3;
                if (d == 3 && undecidedAtActivation.contains(p)) d = 4;
                if (d == 4 && elided.contains(p)) d = 5;
                if (d == 5 && eBefore) d = 6;
                if (outOfOrder) mark("a replica executes L (read served, or write applied) before E's write");
                if (outOfOrder && eBefore) mark("... and E decided before L");
                if (elided.contains(p) && !eBefore) mark("L Stable without E at a replica, E not decided before L");
                if (undecidedAtActivation.contains(p) && eBefore) mark("E undecided at activation, decided before L (any execution order)");
                if (activatedFor.contains(p) && !undecidedAtActivation.contains(p)) mark("activated with E already decided");
                if (readBefore.contains(p)) mark("L's read served before E's write applied (after activation)");
                reach(d);
            }
        }
    }

    /**
     * not-accept-precommitted (Commands.maybeRejectAccept accepts a NotAccept at a replica already PreCommitted).
     * Route (bench/BC-funnels/nap-scen.trace, the Scenario reproducer at -keys 2): an invalidation of a two-shard T
     * sends NotAccept; a higher-ballot recovery decides T, its commit missing a replica Y; Y learns T's executeAt
     * without deps (PreCommitted: a Waiting fetch, answered for the other shard) before the stale NotAccept arrives,
     * without having promised a higher ballot; Y accepts it (an exception, or an invalidation quorum).
     */
    static final class NotAcceptPrecommitted extends Probe
    {
        @Override String[] steps()
        {
            return new String[] { "a transaction of 2 keys", "NotAccept sent for it", "decided while a NotAccept is in flight to a replica not yet PreCommitted",
                                  "a store PreCommitted with a NotAccept in flight to it", "... not promised beyond the NotAccept's ballot", "activated" };
        }

        final Set<TxnId> precommittedInFlight = new LinkedHashSet<>(), decidedUnpromised = new LinkedHashSet<>();
        /** (the round search's sub-goals) a store PreCommitted whose promise is at most the highest NotAccept ballot sent for it so far (ZERO if none) */
        final Set<TxnId> precommittedUnpromised = new LinkedHashSet<>();
        final Map<TxnId, accord.primitives.Ballot> notAcceptBallot = new HashMap<>();
        final Set<TxnId> applySent = new LinkedHashSet<>();
        final Set<TxnId> notAccept = new LinkedHashSet<>(), decidedWhileInFlight = new LinkedHashSet<>(), window = new LinkedHashSet<>(), precommittedEver = new LinkedHashSet<>();
        final Map<Node.Id, String> lastDelivered = new HashMap<>();
        final Map<String, Integer> causes = new TreeMap<>();

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            if (m.message() instanceof Accept.NotAccept)
            {
                notAccept.add(id);
                notAcceptBallot.merge(id, ((Accept.NotAccept) m.message()).ballot, (a, b) -> a.compareTo(b) >= 0 ? a : b);
            }
            // (a sub-goal of the promise: Commit, Accept and BeginRecovery raise a replica's promise to their ballot, an Apply does not)
            if (m.message() instanceof accord.messages.Apply && id != null) applySent.add(id);
        }

        @Override void delivered(DirectedNetwork.InFlight m, TxnId id)
        {
            lastDelivered.put(m.dst(), m.message().getClass().getSimpleName());
        }

        @Override void poll()
        {
            for (TxnId id : txns)
            {
                for (Node node : nodes())
                {
                    Command c = commandAt(node, id);
                    if (c != null && c.saveStatus().status == Status.PreCommitted && precommittedEver.add(id))
                        causes.merge(lastDelivered.getOrDefault(node.id(), "?"), 1, Integer::sum);
                    // (the promise a fetch passes on: a replica that knows the decision, having promised no ballot)
                    if (c != null && c.known().isExecuteAtKnown() && !c.known().isInvalidated() && c.promised().equals(accord.primitives.Ballot.ZERO) && decidedUnpromised.add(id))
                        mark("a replica knows the decision with no promise (" + c.saveStatus().status + ")");
                    for (DelayedCommandStore store : LocalCommands.stores(node))
                    {
                        Command sc = LocalCommands.get(store, id);
                        if (sc != null && sc.saveStatus().status == Status.PreCommitted
                            && sc.promised().compareTo(notAcceptBallot.getOrDefault(id, accord.primitives.Ballot.ZERO)) <= 0)
                            precommittedUnpromised.add(id);
                    }
                }
            }
            if (!notAccept.isEmpty())
            {
                for (Map.Entry<DirectedNetwork.InFlight, TxnId> e : inFlight.entrySet())
                {
                    if (!(e.getKey().message() instanceof Accept.NotAccept)) continue;
                    TxnId id = e.getValue();
                    Node to = sim.nodes().get(e.getKey().dst());
                    if (to == null) continue;
                    Status s = statusAt(to, id);
                    if (s.compareTo(Status.PreCommitted) < 0 && decided(id)) decidedWhileInFlight.add(id);
                    // per store (a NotAccept is scoped to its keys; the other key's store may be further on)
                    for (DelayedCommandStore store : LocalCommands.stores(to))
                    {
                        Command c = LocalCommands.get(store, id);
                        if (c == null || c.saveStatus().status != Status.PreCommitted) continue;
                        precommittedInFlight.add(id);
                        if (c.promised().compareTo(((Accept.NotAccept) e.getKey().message()).ballot) <= 0)
                            window.add(id);
                    }
                }
            }
        }

        @Override void activated(Faults.Fault fault)
        {
            if (deliveringMessage == null || delivering == null) return;
            Node to = sim.nodes().get(deliveringMessage.dst());
            for (DelayedCommandStore store : LocalCommands.stores(to))
            {
                Command c = LocalCommands.get(store, delivering);
                if (c == null || c.saveStatus().status != Status.PreCommitted) continue;
                // (a NotAccept processed locally, at its sender, is not a delivery: the last delivery is then another message)
                if (!(deliveringMessage.message() instanceof Accept.NotAccept))
                    mark("activated outside a NotAccept delivery (local?) at a store " + (c.partialTxn() == null ? "without" : "with") + " the definition, " + c.saveStatus() + ", promised " + (c.promised().equals(accord.primitives.Ballot.ZERO) ? "ZERO" : "non-zero"));
                else
                    mark("activated at a store " + (c.partialTxn() == null ? "without" : "with") + " the definition, " + c.saveStatus()
                         + (c.promised().compareTo(((Accept.NotAccept) deliveringMessage.message()).ballot) > 0 ? ", promised beyond its ballot (rejected)" : ", not promised beyond"));
            }
        }

        @Override void finish()
        {
            boolean twoKeys = false;
            for (Genome.PlanGenes plan : genome.plans) twoKeys |= plan.keys.length > 1;
            if (!twoKeys) return;
            reach(1);
            for (TxnId id : txns)
            {
                int d = 1;
                if (notAccept.contains(id)) d = 2;
                if (d == 2 && decidedWhileInFlight.contains(id)) d = 3;
                if (d == 3 && precommittedInFlight.contains(id)) d = 4;
                if (d == 4 && window.contains(id)) d = 5;
                if (d == 5 && activated) d = 6;
                reach(d);
            }
            if (!precommittedEver.isEmpty()) mark("some replica PreCommitted");
            // (the round search's sub-goals, as marginals)
            if (!applySent.isEmpty()) mark("an Apply sent");
            if (!precommittedUnpromised.isEmpty()) mark("a store PreCommitted with promise <= the NotAccept ballot (or ZERO)");
            if (!precommittedUnpromised.isEmpty() && !notAccept.isEmpty()) mark("... and a NotAccept sent for it");
            for (String cause : causes.keySet()) mark("PreCommitted after delivery of " + cause);
            if (window.isEmpty() && activated) mark("activated outside the observed window");
        }

        @Override double score()
        {
            // (sub-goals of step 5, the promise: an Apply sent (Commit, Accept and BeginRecovery raise the promise, Apply does not); a replica that knows the decision unpromised (a fetch source); a PreCommitted store unpromised, with or without a NotAccept in flight)
            // (the chain's steps 2-4 and the three sub-goals count alike, so that a run may trade one for another; the window counts most)
            if (depth >= 5) return 10 + depth;
            return Math.max(0, depth - 1) + (applySent.isEmpty() ? 0 : 1) + (decidedUnpromised.isEmpty() ? 0 : 1) + (precommittedUnpromised.isEmpty() ? 0 : 1);
        }

        @Override String subGoals()
        {
            return (applySent.isEmpty() ? "" : "P") + (decidedUnpromised.isEmpty() ? "" : "A") + (precommittedUnpromised.isEmpty() ? "" : "B");
        }
    }

    /**
     * replica-execution and replica-execution-detects (and their -fixed configs; the same probe). Site 1:
     * ReadData.actionFor answers OBSOLETE (Redundant) to the coordinator's read of a blind write already PreApplied,
     * where the fix executes it (reading nothing, replying with the uniqueHlc). Route: a single-key blind write W; a
     * replica X reaches PreApplied for W (replica execution) while the coordinator's read of W to X is in flight; it is
     * delivered (activation); the coordinator lacks the reply it needs. Marginals ("S1 ...", per run) follow such a W:
     * the replies to its reads from replicas that had applied it, whether the coordinator got any ReadOk, the client's
     * outcome, and whether a later conflicting write was already applied at X when the read arrived. Site 2 (reachable
     * only with writes bypassing the safe store, i.e. replica-execution-detects): a replica's own execution of a
     * non-blind write reads asynchronously (a later task on the store) and, under the fix, applies only if the data
     * read holds no write at or above its uniqueHlc; the fault ignores that check's failure (an activation, counted since
     * 2026-12-05; step 5 counts site 1's only). Marginals ("S2 ...") count the
     * window: ListData.validateReply detecting a future write, by caller (under -fixed configs this is exactly where
     * the fault would apply with wrong data), and an Apply delivered where such a write is ReadyToExecute.
     */
    static final class ReplicaExecution extends Probe
    {
        @Override String[] steps()
        {
            return new String[] { "a single-key blind write", "a read (ReadData) of it sent", "a replica PreApplied with its read in flight",
                                  "its read delivered there", "activated" };
        }

        final Set<TxnId> readSent = new LinkedHashSet<>(), window = new LinkedHashSet<>(), deliveredLate = new LinkedHashSet<>(), blind = new LinkedHashSet<>();
        final Set<TxnId> nonBlind = new LinkedHashSet<>(), gotReadOk = new LinkedHashSet<>();
        final Map<TxnId, Object> keyOf = new HashMap<>();
        final Map<TxnId, String> outcome = new HashMap<>();

        @Override void attach(DirectedSimulation sim, Genome genome)
        {
            super.attach(sim, genome);
            accord.impl.list.ListData.onValidate = this::validated;
        }

        /** site 1's activations (ReadData), apart from site 2's (Commands, counted since Request 21's follow-up) */
        boolean site1Activated;

        @Override void activated(Faults.Fault fault)
        {
            // (the activating site: the first frame outside Faults and this tool)
            boolean site2 = StackWalker.getInstance().walk(st -> st.map(StackWalker.StackFrame::getClassName)
                                                                  .filter(c -> !c.startsWith("accord.api.ProtocolModifiers") && !c.startsWith("accord.test.impl.directed.FaultFunnels"))
                                                                  .findFirst().orElse("")).equals("accord.local.Commands");
            if (site2) mark("S2 activated: replica execution applied despite a failed validateReply");
            else site1Activated = true;
        }

        void validated(TxnId id, boolean passed)
        {
            String caller = StackWalker.getInstance().walk(s -> s.map(f -> f.getClassName())
                                                                 .filter(c -> c.startsWith("accord.local.Commands") || c.startsWith("accord.messages."))
                                                                 .findFirst().orElse("other"));
            caller = caller.substring(caller.lastIndexOf('.') + 1);
            int dollar = caller.indexOf('$');
            if (dollar > 0) caller = caller.substring(0, dollar);
            mark("S2 validateReply " + (passed ? "passed" : "detected a future write") + ", in " + caller + (blind.contains(id) ? " (blind W)" : nonBlind.contains(id) ? " (non-blind single-key W)" : ""));
        }

        @Override public void onClientReply(accord.impl.basic.Packet reply)
        {
            if (!(reply.message instanceof accord.impl.list.ListResult)) return;
            accord.impl.list.ListResult r = (accord.impl.list.ListResult) reply.message;
            if (r.txnId != null && r.status() != accord.impl.list.ListResult.Status.HeartBeat && r.status() != accord.impl.list.ListResult.Status.Other)
                outcome.putIfAbsent(r.txnId, r.status().name());
        }

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            Object msg = m.message();
            if (msg instanceof ReadData && isClient(id)) readSent.add(id);
            if (m.isReply() && id != null && blind.contains(id) && (msg instanceof ReadData.ReadOk || msg instanceof ReadData.CommitOrReadNack))
            {
                Node from = sim.nodes().get(m.src());
                Status s = from == null ? Status.NotDefined : statusAt(from, id);
                boolean ok = msg instanceof ReadData.ReadOk;
                if (ok) gotReadOk.add(id);
                if (s == Status.PreApplied || s == Status.Applied)
                    mark("S1 a read of a blind W answered " + (ok ? "ReadOk" : msg.toString()) + " by a replica that had applied W");
            }
            if (msg instanceof accord.messages.PreAccept && id.kind() == Txn.Kind.Write)
            {
                accord.primitives.PartialTxn txn = ((accord.messages.PreAccept) msg).partialTxn;
                if (txn == null) return;
                boolean noRead = txn.read() == null || txn.read().keys().isEmpty();
                if (noRead && txn.keys().size() == 1) blind.add(id);
                else if (noRead) mark("blind write of " + txn.keys().size() + " keys");
                else if (txn.keys().size() == 1) nonBlind.add(id);
                if (txn.keys().size() == 1) keyOf.putIfAbsent(id, txn.keys().get(0));
            }
        }

        @Override void poll()
        {
            for (Map.Entry<DirectedNetwork.InFlight, TxnId> e : inFlight.entrySet())
            {
                if (!(e.getKey().message() instanceof ReadData) || !blind.contains(e.getValue())) continue;
                Node to = sim.nodes().get(e.getKey().dst());
                if (to == null) continue;
                Status s = statusAt(to, e.getValue());
                if (s == Status.PreApplied || s == Status.Applied) window.add(e.getValue());
            }
        }

        @Override void delivered(DirectedNetwork.InFlight m, TxnId id)
        {
            if (m.message() instanceof accord.messages.Apply && nonBlind.contains(id))
            {
                Node to = sim.nodes().get(m.dst());
                Command c = to == null ? null : commandAt(to, id);
                if (c != null && c.saveStatus() == accord.primitives.SaveStatus.ReadyToExecute)
                    mark("S2 an Apply delivered where a non-blind single-key W is ReadyToExecute");
            }
            if (!(m.message() instanceof ReadData) || !blind.contains(id)) return;
            Node to = sim.nodes().get(m.dst());
            Status s = to == null ? Status.NotDefined : statusAt(to, id);
            if (s != Status.PreApplied && s != Status.Applied) return;
            deliveredLate.add(id);
            Command w = commandAt(to, id);
            Object key = keyOf.get(id);
            if (w == null || w.executeAt() == null || key == null) return;
            for (Map.Entry<TxnId, Object> e : keyOf.entrySet())
            {
                if (e.getKey().equals(id) || !key.equals(e.getValue())) continue;
                Command later = commandAt(to, e.getKey());
                if (later != null && later.executeAt() != null && later.executeAt().compareTo(w.executeAt()) > 0
                    && later.saveStatus().status.compareTo(Status.PreApplied) >= 0 && !later.saveStatus().is(Status.Invalidated))
                {
                    mark("S1 a later conflicting write applied at the replica before W's read arrived (" + (blind.contains(e.getKey()) ? "blind" : "non-blind") + ")");
                    break;
                }
            }
        }

        @Override void finish()
        {
            accord.impl.list.ListData.onValidate = null;
            for (TxnId id : blind)
            {
                int d = 1;
                if (readSent.contains(id)) d = 2;
                if (d == 2 && window.contains(id)) d = 3;
                if (d == 3 && deliveredLate.contains(id)) d = 4;
                if (d == 4 && site1Activated) d = 5;
                reach(d);
                if (d >= 4)
                {
                    mark("S1 W read late: coordinator got " + (gotReadOk.contains(id) ? "a ReadOk" : "no ReadOk"));
                    mark("S1 W read late: client outcome " + outcome.getOrDefault(id, "none"));
                }
            }
            for (TxnId id : readSent) if (!blind.contains(id) && id.kind() == Txn.Kind.Write) { mark("read sent for a non-blind write"); break; }
        }
    }

    /**
     * privileged-multi-key (privileged coordinator fast paths for transactions of several keys or shards). No harm
     * route is known (no genuine detection ever; the fixing commit has no test): the steps count how far runs go
     * towards a recovery that must reason about such a transaction's privileged fast path.
     */
    static final class PrivilegedMultiKey extends Probe
    {
        @Override String[] steps()
        {
            return new String[] { "a transaction of 2 keys", "activated", "a privileged multi-key T committed on the fast path",
                                  "a recovery of T, or of a conflicting transaction, begun before T is Stable everywhere" };
        }

        final Set<TxnId> multiKey = new LinkedHashSet<>(), fastCommitted = new LinkedHashSet<>(), recoveredInWindow = new LinkedHashSet<>();

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            if (!isClient(id)) return;
            if (m.message() instanceof accord.messages.PreAccept)
            {
                accord.primitives.PartialTxn txn = ((accord.messages.PreAccept) m.message()).partialTxn;
                if (txn != null && txn.keys().size() > 1 && id.fastPath() != TxnId.FastPath.Unoptimised) multiKey.add(id);
            }
            if (m.message() instanceof Commit && String.valueOf(m.message()).contains("FastPath") && multiKey.contains(id)) fastCommitted.add(id);
            if (m.message() instanceof BeginRecovery)
            {
                for (TxnId t : fastCommitted)
                {
                    if (!t.equals(id) && t.kind() != Txn.Kind.Write && id.kind() != Txn.Kind.Write) continue;
                    boolean stableEverywhere = true;
                    for (Node node : nodes())
                    {
                        Status s = statusAt(node, t);
                        if (s.compareTo(Status.Stable) < 0 && commandAt(node, t) != null) stableEverywhere = false;
                    }
                    if (!stableEverywhere) recoveredInWindow.add(t);
                }
            }
        }

        @Override void finish()
        {
            boolean twoKeys = false;
            for (Genome.PlanGenes plan : genome.plans) twoKeys |= plan.keys.length > 1;
            if (!twoKeys) return;
            reach(1);
            if (activated) reach(2);
            if (activated && !fastCommitted.isEmpty()) reach(3);
            if (activated && !recoveredInWindow.isEmpty()) reach(4);
            if (!multiKey.isEmpty()) mark("a privileged multi-key TxnId");
            for (TxnId t : multiKey)
            {
                int most = 0;
                for (Node node : nodes())
                {
                    int n = 0;
                    for (DelayedCommandStore store : LocalCommands.stores(node)) if (LocalCommands.get(store, t) != null) ++n;
                    most = Math.max(most, n);
                }
                mark("a privileged multi-key TxnId held by at most " + most + " command store(s) per node");
            }
        }
    }

    /** as FaultBench.outcome, keeping the failure's cause (class and message, cut) in {@code cause[0]} */
    static String outcomeWithCause(Genome genome, DirectedBurn.Result result, String[] cause)
    {
        cause[0] = null;
        try
        {
            DirectedBurn.run(genome, result);
            return "passed";
        }
        catch (accord.burn.SimulationException e)
        {
            Throwable c = e.getCause() == null ? e : e.getCause();
            Throwable root = c;
            while (root.getCause() != null && root.getCause() != root) root = root.getCause();
            for (Throwable sup : c.getSuppressed()) { root = sup; while (root.getCause() != null && root.getCause() != root) root = root.getCause(); break; }
            StackTraceElement[] st = root.getStackTrace();
            String text = c.getClass().getSimpleName() + ": " + c.getMessage() + " <- " + root.getClass().getSimpleName() + ": " + root.getMessage()
                          + (st.length > 0 ? " at " + st[0] : "") + (st.length > 1 ? " < " + st[1] : "");
            cause[0] = text.length() > 400 ? text.substring(0, 400) + "..." : text;
            return FaultBench.isBudgetExceeded(c) ? "limit" : FaultBench.classify(c);
        }
    }

    static final String[] lastCause = new String[1];

    static Probe probe(String fault)
    {
        switch (fault)
        {
            case "propose-no-mark-unstable": return new ProposeNoMarkUnstable();
            case "not-accept-precommitted": return new NotAcceptPrecommitted();
            case "replica-execution": case "replica-execution-fixed": case "replica-execution-detects": case "replica-execution-detects-fixed": return new ReplicaExecution();
            case "privileged-multi-key": return new PrivilegedMultiKey();
            default: throw new IllegalArgumentException("no funnel for " + fault);
        }
    }

    public static void main(String[] args)
    {
        String fault = null, armsText = "base=";
        boolean failures = false;
        int runs = 1000, examples = 0, examplesDepth = -1;
        String scheduleFiles = null;
        String searchSchedule = null, searchKeys = ".*", searchOut = null, searchTargets = null, searchSalts = null;
        long searchSteps = 1000, searchSeed = 1, searchRestart = 2000;
        boolean searchList = false;
        long seed = 0x5EED0000L;
        StringBuilder shared = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-fault": fault = args[i + 1]; break;
                case "-arms": armsText = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-seed": seed = Long.decode(args[i + 1]); break;
                case "-failures": failures = Boolean.parseBoolean(args[i + 1]); break;
                case "-examples": examples = Integer.parseInt(args[i + 1]); break;
                case "-examples-depth": examplesDepth = Integer.parseInt(args[i + 1]); break;
                case "-schedule-files": scheduleFiles = args[i + 1]; break;
                case "-search-schedule": searchSchedule = args[i + 1]; break;
                case "-search-keys": searchKeys = args[i + 1]; break;
                case "-search-steps": searchSteps = Long.parseLong(args[i + 1]); break;
                case "-search-seed": searchSeed = Long.decode(args[i + 1]); break;
                case "-search-restart": searchRestart = Long.parseLong(args[i + 1]); break;
                case "-search-out": searchOut = args[i + 1]; break;
                case "-search-list": searchList = Boolean.parseBoolean(args[i + 1]); break;
                case "-search-targets": searchTargets = args[i + 1]; break;
                case "-search-salts": searchSalts = args[i + 1]; break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        Map<String, String> arms = new LinkedHashMap<>();
        for (String spec : armsText.split("\\|"))
        {
            int eq = spec.indexOf('=');
            arms.put(eq < 0 ? spec : spec.substring(0, eq), eq < 0 ? "" : spec.substring(eq + 1).trim());
        }
        FaultBench.Config cfg = FaultBench.config(fault);
        List<ScenarioOptions> options = new ArrayList<>();
        for (String params : arms.values())
            options.add(ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + (shared.indexOf("-director ") >= 0 ? "" : " -director schedule") + (params.isEmpty() ? "" : " -schedule-params " + params)));
        List<String> armNames = new ArrayList<>(arms.keySet());
        String[] chain = probe(fault).steps();
        int failedStep = chain.length + 1;
        if (searchSchedule != null)
        {
            RoundSearch search = new RoundSearch(fault, cfg, options.get(0), seed, java.util.regex.Pattern.compile(searchKeys), searchOut, searchTargets);
            if (searchSalts != null) search.salts.addAll(java.util.Arrays.asList(searchSalts.split(",")));
            search
                .run(searchSchedule, searchSteps, searchSeed, searchRestart, searchList);
            return;
        }
        long[][] counts = new long[arms.size()][chain.length + 3];
        List<Map<String, Long>> marginals = new ArrayList<>();
        List<List<String>> deepest = new ArrayList<>();
        for (int a = 0 ; a < arms.size() ; ++a) { marginals.add(new TreeMap<>()); deepest.add(new ArrayList<>()); }
        double[] cpu = new double[arms.size()];
        if (scheduleFiles != null)
        {
            // (constructed schedules) each file replayed on genome -seed under the first arm: its chain depth and outcome
            for (String file : scheduleFiles.split(","))
            {
                cfg.apply();
                accord.test.impl.directed.schedule.Schedule schedule;
                try { schedule = accord.test.impl.directed.schedule.Schedule.parse(new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(file)))); }
                catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
                Genome genome = Genome.random(seed, options.get(0));
                Probe probe = probe(fault);
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                r.schedule = schedule;
                r.onAttach = (simulation, result) -> {
                    probe.attach(simulation, genome);
                    java.util.function.Consumer<Faults.Fault> prior = Faults.onActivated;
                    Faults.onActivated = f -> { if (cfg.faults.contains(f)) probe.onActivated(f); if (prior != null) prior.accept(f); };
                };
                long before = FaultBench.activations(cfg.faults);
                String outcome = FaultBench.outcome(genome, r);
                Faults.onActivated = null;
                probe.finish();
                String why = "passed".equals(outcome) ? null : FaultBench.unattributed(cfg, genome, before);
                System.out.printf("SCHEDULE %s depth %d outcome %s%s %s%n", file.substring(file.lastIndexOf('/') + 1), probe.depth, outcome,
                                  "passed".equals(outcome) ? "" : why == null ? " attributed" : " unattributed (" + why + ")", probe.marginals);
            }
            return;
        }
        System.out.printf("FAULT-FUNNEL %s shared%s, %d runs per arm, seed 0x%X%n", fault, shared, runs, seed);
        for (int i = 0 ; i < runs ; ++i)
        {
            cfg.apply();
            for (int a = 0 ; a < options.size() ; ++a)
            {
                Genome genome = Genome.random(seed + i, options.get(a));
                Probe probe = probe(fault);
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                r.onAttach = (simulation, result) -> {
                    probe.attach(simulation, genome);
                    java.util.function.Consumer<Faults.Fault> prior = Faults.onActivated;
                    Faults.onActivated = f -> { if (cfg.faults.contains(f)) probe.onActivated(f); if (prior != null) prior.accept(f); };
                };
                long before = FaultBench.activations(cfg.faults);
                String outcome = outcomeWithCause(genome, r, lastCause);
                Faults.onActivated = null;
                probe.finish();
                boolean failed = !"passed".equals(outcome);
                String why = failed ? FaultBench.unattributed(cfg, genome, before) : null;
                int depth = probe.depth;
                if (depth == chain.length && failed) depth = why == null ? failedStep + 1 : failedStep;
                else if (failed) probe.mark(why == null ? "failed (attributed) off the chain at step " + depth : "failed (unattributed) off the chain");
                for (int s = 0 ; s <= Math.min(depth, chain.length + 2) ; ++s) counts[a][s]++;
                for (String m : probe.marginals) marginals.get(a).merge(m, 1L, Long::sum);
                if (depth >= (examplesDepth < 0 ? chain.length : examplesDepth) && !failed && deepest.get(a).size() < examples) deepest.get(a).add(String.format("0x%X", seed + i));
                if (failed && failures)
                    System.out.printf("FAIL %s %s seed 0x%X depth %d outcome %s attributed %s cause %s%n", fault, armNames.get(a), seed + i, probe.depth, outcome, why == null ? "yes" : "no (" + why + ")", lastCause[0]);
                cpu[a] += r.cpuNanos / 1e9;
            }
        }
        for (int a = 0 ; a < arms.size() ; ++a)
        {
            long n = counts[a][0];
            System.out.printf("ARM %s: %d runs, %.0f runs/s%n", armNames.get(a), n, n / Math.max(1e-9, cpu[a]));
            for (int s = 1 ; s <= chain.length + 2 ; ++s)
            {
                String name = s <= chain.length ? chain[s - 1] : s == failedStep ? "failed" : "failed, attributed";
                long prev = counts[a][s - 1];
                System.out.printf("  %d %-90s %8d  per run %.2e  step %s%n", s, name, counts[a][s], counts[a][s] / (double) n,
                                  prev == 0 ? "-" : String.format("%.4f", counts[a][s] / (double) prev));
            }
            for (Map.Entry<String, Long> e : marginals.get(a).entrySet())
                System.out.printf("  marginal %-84s %8d  per run %.2e%n", e.getKey(), e.getValue(), e.getValue() / (double) n);
            if (!deepest.get(a).isEmpty()) System.out.println("  deepest (passed) seeds: " + String.join(" ", deepest.get(a)));
        }
    }

    /**
     * (the round search, for constructed schedules) a local search over the genes of selected rounds of one schedule on
     * one genome: from the schedule's materialised form (every opened round's genes explicit), each step changes one or
     * two rounds whose keys match {@code -search-keys} (a field stepped as LEVELS_ROUND does, or, 1 in 3, the round's
     * genes redrawn from the schedule's distribution), replays, and keeps the change if the probe's {@link Probe#score}
     * is not lower (neutral drift); it restarts from the base after {@code -search-restart} steps without a gain. Prints
     * each new best and each run deeper than any before or failing (its schedule written under {@code -search-out}).
     * {@code -search-targets "key@id=D|N,..."} adds per-recipient targets (a round's requests to a recipient delivered,
     * or not), counted before the probe's score; {@code -search-salts a,b} lets a step redraw those salts of the
     * schedule's keyed draws (e.g. plog:T0). {@code -search-list true} prints the base's matching rounds and each
     * recipient's outcome.
     * Measurement only.
     */
    static final class RoundSearch
    {
        final String fault;
        final FaultBench.Config cfg;
        final ScenarioOptions options;
        final long genomeSeed;
        final java.util.regex.Pattern keys;
        final @javax.annotation.Nullable String out;

        /** per-recipient targets (round key -> recipient id -> delivered or not), from {@code -search-targets "key@id=D|N,..."} */
        final Map<String, Map<String, Boolean>> targets = new TreeMap<>();
        /** salts of the schedule's keyed draws (Schedule#salts, e.g. plog:T0, unplanned:T0.HOME) a step may redraw instead of a round ({@code -search-salts}) */
        final List<String> salts = new ArrayList<>();

        RoundSearch(String fault, FaultBench.Config cfg, ScenarioOptions options, long genomeSeed, java.util.regex.Pattern keys, @javax.annotation.Nullable String out, @javax.annotation.Nullable String targetText)
        {
            this.fault = fault; this.cfg = cfg; this.options = options; this.genomeSeed = genomeSeed; this.keys = keys; this.out = out;
            if (targetText != null)
            {
                for (String t : targetText.split(","))
                {
                    int at = t.lastIndexOf('@'), eq = t.lastIndexOf('=');
                    targets.computeIfAbsent(t.substring(0, at), k -> new TreeMap<>()).put(t.substring(at + 1, eq), t.substring(eq + 1).equals("D"));
                }
            }
        }

        /** the number of targets met: a recipient's requests of the round delivered (D: at least one), or none delivered (N: also if none sent) */
        int targetsMet(Map<String, Map<String, Boolean>> delivered)
        {
            int met = 0;
            for (Map.Entry<String, Map<String, Boolean>> t : targets.entrySet())
                for (Map.Entry<String, Boolean> r : t.getValue().entrySet())
                {
                    Map<String, Boolean> got = delivered.get(t.getKey());
                    boolean d = got != null && Boolean.TRUE.equals(got.get(r.getKey()));
                    if (d == r.getValue()) ++met;
                }
            return met;
        }

        static final class Eval
        {
            double score;
            int depth, met;
            String outcome, subGoals;
            boolean failed, attributed;
            Set<String> marginals;
            accord.test.impl.directed.schedule.Schedule materialised;
            List<String> keys = new ArrayList<>();
            Map<String, String> rounds = new TreeMap<>();
        }

        Eval eval(accord.test.impl.directed.schedule.Schedule schedule, boolean list)
        {
            cfg.apply();
            Genome genome = Genome.random(genomeSeed, options);
            Probe probe = probe(fault);
            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            r.schedule = schedule;
            Map<DirectedNetwork.InFlight, String> fates = new IdentityHashMap<>();
            Map<DirectedNetwork.InFlight, accord.test.impl.directed.schedule.Round> roundOf = new IdentityHashMap<>();
            r.onAttach = (simulation, result) -> {
                probe.attach(simulation, genome);
                if (list || !targets.isEmpty())
                {
                    simulation.network().addListener(new DirectedNetwork.Listener()
                    {
                        @Override public void onSend(DirectedNetwork.InFlight m)
                        {
                            if (m.isReply() || result.parts == null) return;
                            accord.test.impl.directed.schedule.Round round = result.parts.round(m);
                            if (round != null) { roundOf.put(m, round); fates.put(m, "inflight"); }
                        }
                        @Override public void onDeliver(DirectedNetwork.InFlight m) { if (fates.containsKey(m)) fates.put(m, "dlvr@" + simulation.calls()); }
                        @Override public void onDrop(DirectedNetwork.InFlight m) { if (fates.containsKey(m)) fates.put(m, "drop@" + simulation.calls()); }
                        @Override public void onFail(DirectedNetwork.InFlight m) { if (fates.containsKey(m)) fates.put(m, "fail@" + simulation.calls()); }
                    });
                }
                java.util.function.Consumer<Faults.Fault> prior = Faults.onActivated;
                Faults.onActivated = f -> { if (cfg.faults.contains(f)) probe.onActivated(f); if (prior != null) prior.accept(f); };
            };
            long before = FaultBench.activations(cfg.faults);
            Eval e = new Eval();
            e.outcome = FaultBench.outcome(genome, r);
            Faults.onActivated = null;
            probe.finish();
            e.failed = !"passed".equals(e.outcome) && !"limit".equals(e.outcome);
            e.attributed = e.failed && FaultBench.unattributed(cfg, genome, before) == null;
            e.depth = probe.depth;
            e.score = e.attributed ? 1000 : probe.score();
            e.subGoals = probe.subGoals();
            e.marginals = probe.marginals;
            accord.test.impl.directed.schedule.RoundEngine engine = r.director instanceof accord.test.impl.directed.schedule.RoundEngine ? (accord.test.impl.directed.schedule.RoundEngine) r.director : null;
            if (engine == null) throw new IllegalStateException("the round search needs the levels model (RoundEngine)");
            e.materialised = engine.materialised();
            for (String key : engine.openedRoundKeys().keySet())
                if (keys.matcher(key).matches()) e.keys.add(key);
            for (Map.Entry<DirectedNetwork.InFlight, accord.test.impl.directed.schedule.Round> m : roundOf.entrySet())
            {
                String key = engine.computedKeyOf(m.getValue());
                if (key == null || !keys.matcher(key).matches()) continue;
                e.rounds.merge(key, m.getKey().message().getClass().getSimpleName() + " " + m.getKey().src() + "->" + m.getKey().dst() + ":" + fates.get(m.getKey()), (a, b) -> a + ", " + b);
            }
            if (!targets.isEmpty())
            {
                Map<String, Map<String, Boolean>> delivered = new TreeMap<>();
                for (Map.Entry<DirectedNetwork.InFlight, accord.test.impl.directed.schedule.Round> m : roundOf.entrySet())
                {
                    String key = engine.computedKeyOf(m.getValue());
                    if (key == null || !targets.containsKey(key)) continue;
                    String f = fates.get(m.getKey());
                    delivered.computeIfAbsent(key, k -> new TreeMap<>()).merge(m.getKey().dst().toString(), f != null && f.startsWith("dlvr"), Boolean::logicalOr);
                }
                e.met = targetsMet(delivered);
                // (targets first, then the probe's score; the window or a failure above all)
                if (e.score < 10) e.score += 10 * e.met;
                else e.score += 1000;
            }
            return e;
        }

        void run(String file, long steps, long seed, long restartAfter, boolean list)
        {
            accord.test.impl.directed.schedule.Schedule base;
            try { base = accord.test.impl.directed.schedule.Schedule.parse(new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(file)))); }
            catch (java.io.IOException ex) { throw new java.io.UncheckedIOException(ex); }
            Eval e0 = eval(base, list);
            System.out.printf("SEARCH base depth %d score %.2f outcome %s goals %s targets %d keys %d %s%n", e0.depth, e0.score, e0.outcome, e0.subGoals, e0.met, e0.keys.size(), e0.marginals);
            if (list)
            {
                for (Map.Entry<String, String> m : e0.rounds.entrySet())
                    if (keys.matcher(m.getKey()).matches())
                    System.out.println("ROUND " + m.getKey() + " " + m.getValue());
                Eval again = eval(accord.test.impl.directed.schedule.Schedule.parse(e0.materialised.toText()), false);
                System.out.printf("SEARCH materialised replay depth %d score %.2f outcome %s%n", again.depth, again.score, again.outcome);
            }
            if (out != null) new java.io.File(out).mkdirs();
            accord.utils.RandomSource random = new accord.utils.DefaultRandom(seed);
            Eval cur = e0, best = e0;
            long lastGain = 0, hits = 0, restarts = 0, failed = 0, unattributed = 0;
            int bestDepth = e0.depth;
            Map<String, Long> depths = new TreeMap<>();
            long start = System.nanoTime();
            for (long step = 1 ; step <= steps ; ++step)
            {
                if (cur.keys.isEmpty()) break;
                accord.test.impl.directed.schedule.Schedule cand = accord.test.impl.directed.schedule.Schedule.parse(cur.materialised.toText());
                int changes = 1 + random.nextInt(2);
                StringBuilder what = new StringBuilder();
                for (int c = 0 ; c < changes ; ++c)
                {
                    if (!salts.isEmpty() && random.nextInt(5) == 0)
                    {
                        String salt = salts.get(random.nextInt(salts.size()));
                        cand.salts.put(salt, random.nextLong() | 1);
                        what.append(c == 0 ? "" : " ").append("salt ").append(salt);
                        continue;
                    }
                    String key = cur.keys.get(random.nextInt(cur.keys.size()));
                    boolean redraw = random.nextInt(3) == 0;
                    if (redraw) accord.test.impl.directed.schedule.Mutations.redrawRound(cand, key, random);
                    else accord.test.impl.directed.schedule.Mutations.mutateRound(cand, key, random);
                    what.append(c == 0 ? "" : " ").append(redraw ? "redraw " : "mutate ").append(key);
                }
                Eval e;
                try { e = eval(cand, false); }
                catch (RuntimeException ex) { System.out.println("SEARCH step " + step + " error " + ex); continue; }
                depths.merge(e.depth + e.subGoals + (e.failed ? (e.attributed ? " failed" : " failed-unattributed") : ""), 1L, Long::sum);
                if (e.failed) { ++failed; if (!e.attributed) ++unattributed; }
                if (e.depth > bestDepth || e.failed)
                {
                    bestDepth = Math.max(bestDepth, e.depth);
                    ++hits;
                    String name = String.format("hit-%d-d%d%s.schedule", step, e.depth, e.attributed ? "-failed" : "");
                    if (out != null && hits <= 50) write(out + "/" + name, cand);
                    System.out.printf("SEARCH HIT step %d depth %d outcome %s%s goals %s (%s) %s%n", step, e.depth, e.outcome, e.failed ? (e.attributed ? " attributed" : " unattributed") : "", e.subGoals, what, e.marginals);
                }
                if (e.score > best.score)
                {
                    best = e;
                    if (out != null) write(out + "/best-" + step + ".schedule", cand);
                    System.out.printf("SEARCH BEST step %d score %.2f depth %d goals %s targets %d outcome %s (%s)%n", step, e.score, e.depth, e.subGoals, e.met, e.outcome, what);
                }
                if (e.score > cur.score) lastGain = step;
                if (e.score >= cur.score) cur = e;
                if (step - lastGain >= restartAfter) { cur = e0; lastGain = step; ++restarts; }
                if (step % 2000 == 0)
                    System.out.printf("SEARCH progress step %d best %.2f hits %d failed %d restarts %d %.1fs%n", step, best.score, hits, failed, restarts, (System.nanoTime() - start) / 1e9);
            }
            System.out.printf("SEARCH done best %.2f hits %d failed %d (unattributed %d) restarts %d %.1fs%n", best.score, hits, failed, unattributed, restarts, (System.nanoTime() - start) / 1e9);
            for (Map.Entry<String, Long> d : depths.entrySet())
                System.out.printf("SEARCH depth %s %d%n", d.getKey(), d.getValue());
        }

        static void write(String path, accord.test.impl.directed.schedule.Schedule s)
        {
            try { java.nio.file.Files.write(java.nio.file.Paths.get(path), s.toText().getBytes()); }
            catch (java.io.IOException ex) { throw new java.io.UncheckedIOException(ex); }
        }
    }
}
