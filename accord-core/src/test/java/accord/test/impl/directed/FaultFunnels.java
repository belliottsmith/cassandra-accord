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
        final Set<TxnId> notAccept = new LinkedHashSet<>(), decidedWhileInFlight = new LinkedHashSet<>(), window = new LinkedHashSet<>(), precommittedEver = new LinkedHashSet<>();
        final Map<Node.Id, String> lastDelivered = new HashMap<>();
        final Map<String, Integer> causes = new TreeMap<>();

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            if (m.message() instanceof Accept.NotAccept) notAccept.add(id);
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
                if (c != null && c.saveStatus().status == Status.PreCommitted)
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
            for (String cause : causes.keySet()) mark("PreCommitted after delivery of " + cause);
            if (window.isEmpty() && activated) mark("activated outside the observed window");
        }
    }

    /**
     * replica-execution (ReadData.actionFor answers OBSOLETE to a read of a blind write already PreApplied, and
     * Commands skips validateReply). Route: a single-key blind write W; a replica X reaches PreApplied for W (replica
     * execution) while the coordinator's read of W to X is still in flight; it is then delivered (activation); the
     * coordinator lacks the reply it needs (a stall, or a wrong uniqueHlc).
     */
    static final class ReplicaExecution extends Probe
    {
        @Override String[] steps()
        {
            return new String[] { "a single-key blind write", "a read (ReadData) of it sent", "a replica PreApplied with its read in flight",
                                  "its read delivered there", "activated" };
        }

        final Set<TxnId> readSent = new LinkedHashSet<>(), window = new LinkedHashSet<>(), deliveredLate = new LinkedHashSet<>(), blind = new LinkedHashSet<>();

        @Override void sent(DirectedNetwork.InFlight m, TxnId id)
        {
            if (m.message() instanceof ReadData && isClient(id)) readSent.add(id);
            if (m.message() instanceof accord.messages.PreAccept && id.kind() == Txn.Kind.Write)
            {
                accord.primitives.PartialTxn txn = ((accord.messages.PreAccept) m.message()).partialTxn;
                if (txn != null && txn.read() != null && txn.read().keys().isEmpty() && txn.keys().size() == 1) blind.add(id);
                else if (txn != null && (txn.read() == null || txn.read().keys().isEmpty())) mark("blind write of " + txn.keys().size() + " keys");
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
            if (!(m.message() instanceof ReadData) || !blind.contains(id)) return;
            Node to = sim.nodes().get(m.dst());
            Status s = to == null ? Status.NotDefined : statusAt(to, id);
            if (s == Status.PreApplied || s == Status.Applied) deliveredLate.add(id);
        }

        @Override void finish()
        {
            for (TxnId id : blind)
            {
                int d = 1;
                if (readSent.contains(id)) d = 2;
                if (d == 2 && window.contains(id)) d = 3;
                if (d == 3 && deliveredLate.contains(id)) d = 4;
                if (d == 4 && activated) d = 5;
                reach(d);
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

    static Probe probe(String fault)
    {
        switch (fault)
        {
            case "propose-no-mark-unstable": return new ProposeNoMarkUnstable();
            case "not-accept-precommitted": return new NotAcceptPrecommitted();
            case "replica-execution": return new ReplicaExecution();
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
                String outcome = FaultBench.outcome(genome, r);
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
                    System.out.printf("FAIL %s %s seed 0x%X depth %d outcome %s attributed %s%n", fault, armNames.get(a), seed + i, probe.depth, outcome, why == null ? "yes" : "no (" + why + ")");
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
}
