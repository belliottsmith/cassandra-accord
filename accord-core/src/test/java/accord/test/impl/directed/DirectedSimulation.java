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
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.impl.basic.Packet;
import accord.impl.basic.Pending;
import accord.impl.basic.PendingQueue;
import accord.impl.basic.RecurringPendingRunnable;
import accord.impl.progresslog.DefaultProgressLog;
import accord.impl.progresslog.HomePhase;
import accord.impl.progresslog.Progress;
import accord.impl.progresslog.TxnStateKind;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.primitives.TxnId;
import accord.topology.TopologyRandomizer;
import accord.utils.Invariants;

/**
 * Runs a simulation in which the {@link Director} decides each next protocol-relevant event: which message is
 * delivered, dropped or failed; which awaited reply times out; which local timeout fires; which progress log entry runs.
 *
 * Between each decision, all local work that is ready to run (command store tasks, executor tasks) is run to quiescence.
 * The clock is frozen, except that it advances when the director requests it (or has nothing to do) and there are
 * timed tasks pending, in which case the clock advances to the next such task and runs it.
 *
 * Progress log timers never expire by themselves (see {@link accord.impl.basic.TestProgressLogs#FROZEN_NOW_MICROS}),
 * so each scheduled progress log entry is offered as a choice.
 *
 * See {@link DirectedCluster} for running a cluster with a directed simulation.
 */
public class DirectedSimulation
{
    private static final Logger logger = LoggerFactory.getLogger(DirectedSimulation.class);

    public interface Director
    {
        /**
         * @return the decision to make, {@link Decision#ADVANCE} to advance the clock to the next timed task,
         *         or null if the director has nothing it wishes to do (in which case the clock advances if there are
         *         timed tasks pending, and otherwise the simulation terminates)
         */
        @Nullable Decision decide(DirectedSimulation simulation, Choices choices);

        /**
         * @return true if draining ready local work should pause as soon as {@code timeout} is registered, so that the
         *         director has an opportunity to fire it before the local work it guards has completed
         */
        default boolean shouldYieldOnTimeout(DirectedTimeouts.LocalTimeout timeout)
        {
            return false;
        }
    }

    /**
     * Optionally overrides the director's decision; used to explore alternative executions that share a prefix.
     * Since a simulation is deterministic for a given seed, overriding the decision of the Nth call to the director
     * replays the same execution up to that point, and diverges from it only afterwards.
     */
    public interface Perturber
    {
        /**
         * @param call the number of prior calls to the director (including those that returned null or ADVANCE)
         * @return the decision to make instead of {@code original}, or null to accept {@code original}
         */
        @Nullable Decision perturb(long call, @Nullable Decision original, Choices choices);
    }

    /**
     * Observes each decision of a run, e.g. to attribute the messages sent while applying it to the decision
     * (see {@link accord.test.impl.directed.schedule.Rounds}). Must not affect the simulation.
     */
    public interface DecisionListener
    {
        /** the director is about to be called for the {@code call}th time (anything it does directly, e.g. changing topology, happens next) */
        default void beforeDecide(long call) {}

        /**
         * the director's decision (after any perturbation) for the {@code call}th call is about to be applied: null or
         * {@link Decision#ADVANCE} or {@link Decision#ADVANCE_TO_RECURRING} if the clock is to advance (or the run to end)
         */
        default void onDecision(long call, @Nullable Decision decision) {}
    }

    /**
     * The root origin ({@link Pending#origin}) of the work a decision's choice causes, other than delivering a
     * message (whose work has the message's own origin): so that observers can attribute the messages sent, at
     * whatever later point, to the event that began them (see {@link accord.test.impl.directed.schedule.Rounds}).
     * Not recurring, so equivalent for the simulation to the anonymous {@link Pending.Global#NONE} it replaces.
     */
    public static final class Origin implements Pending.Root
    {
        /** the root of work the director does itself (e.g. applying a topology change) */
        public static final Origin DIRECTOR = new Origin(null);

        public final @Nullable Choice choice;

        Origin(@Nullable Choice choice)
        {
            this.choice = choice;
        }

        @Override
        public Pending origin()
        {
            return this;
        }

        @Override
        public String toString()
        {
            return choice == null ? "Origin{director}" : "Origin{" + choice + '}';
        }
    }

    public static final class Decision
    {
        public static final Decision ADVANCE = new Decision(null, null, "advance", "Advance");
        /** advance the clock to the next timed work even if it is only recurring (see {@link Choices#nextAtMillis}) */
        public static final Decision ADVANCE_TO_RECURRING = new Decision(null, null, "advance to recurring", "Advance");

        public final Choice choice;
        public final Choice.Verb verb;
        /** the kind of reason for the decision, independent of what it concerns (e.g. "deliver", "recover") */
        public final String category;
        /** the reason for the decision: its category, and any description of what it concerns (e.g. the plan) */
        public final String reason;

        private Decision(Choice choice, Choice.Verb verb, String category, String reason)
        {
            this.choice = choice;
            this.verb = verb;
            this.category = category;
            this.reason = reason;
        }

        /**
         * @param reason the reason for the decision, which is also its category
         */
        public static Decision of(Choice choice, Choice.Verb verb, String reason)
        {
            return of(choice, verb, reason, reason);
        }

        /**
         * @param category the kind of reason for the decision (see {@link #category})
         * @param about what the decision concerns (e.g. a plan), described in its reason after its category
         */
        public static Decision of(Choice choice, Choice.Verb verb, String category, Object about)
        {
            return of(choice, verb, category, category + ' ' + about);
        }

        private static Decision of(Choice choice, Choice.Verb verb, String category, String reason)
        {
            Invariants.requireArgument(choice.permits(verb), "%s does not permit %s", choice, verb);
            return new Decision(choice, verb, category, reason);
        }

        /**
         * @return a record that the clock was advanced (in the absence of a decision) to {@code nowMillis}
         */
        static Decision advanced(long nowMillis)
        {
            return new Decision(null, null, "advance", "Advanced to " + nowMillis + "ms");
        }

        /**
         * @return a description of what the decision does, without the reason it was made; so that two runs that make
         *         the same decisions for differently described reasons have the same actions
         */
        public String action()
        {
            return choice == null ? reason : verb + " " + choice;
        }

        @Override
        public String toString()
        {
            return choice == null ? reason : verb + " " + choice + " (" + reason + ')';
        }
    }

    /**
     * An insertion-ordered collection of choices, all drawing their {@link Choice#seq} from a shared sequence
     */
    public static class Registry<T extends Choice> implements Iterable<T>
    {
        public static class Sequence
        {
            long next;
        }

        final Sequence sequence;
        final LinkedHashSet<T> items = new LinkedHashSet<>();

        public Registry(Sequence sequence)
        {
            this.sequence = sequence;
        }

        long nextSeq()
        {
            return sequence.next++;
        }

        void add(T item)
        {
            Invariants.require(items.add(item));
        }

        boolean remove(T item)
        {
            return items.remove(item);
        }

        public boolean isEmpty()
        {
            return items.isEmpty();
        }

        public int size()
        {
            return items.size();
        }

        @Override
        public Iterator<T> iterator()
        {
            return Collections.unmodifiableCollection(items).iterator();
        }
    }

    public static class ProgressLogChoice extends Choice
    {
        private static final Verb[] RUN = { Verb.RUN };

        final Node node;
        final CommandStore commandStore;
        public final TxnId txnId;
        public final TxnStateKind runKind;
        public final Progress progress;
        public final HomePhase homePhase;

        ProgressLogChoice(Node node, CommandStore commandStore, TxnId txnId, TxnStateKind runKind, Progress progress, HomePhase homePhase)
        {
            super(-1);
            this.node = node;
            this.commandStore = commandStore;
            this.txnId = txnId;
            this.runKind = runKind;
            this.progress = progress;
            this.homePhase = homePhase;
        }

        @Override public Kind kind() { return Kind.PROGRESS_LOG; }
        @Override public Verb[] verbs() { return RUN; }
        @Override public Node.Id node() { return node.id(); }
        @Override public TxnId txnId() { return txnId; }
        public CommandStore commandStore() { return commandStore; }

        @Override
        void apply(Verb verb)
        {
            commandStore.execute((ExecutionContext.Empty) () -> "Directed ProgressLog", safeStore -> {
                ((DefaultProgressLog) commandStore.unsafeProgressLog()).unsafeRunNow(safeStore, txnId, runKind);
            }, node.agent());
        }

        @Override
        public String describe()
        {
            return "ProgressLog{" + node.id() + ':' + commandStore.id() + ':' + txnId + ':' + runKind + ':' + progress + (runKind == TxnStateKind.Home ? ":" + homePhase : "") + '}';
        }
    }

    /**
     * A flow the director starts itself at a node, not offered by the simulation (PLAN.md Track A2): e.g. a recovery
     * begun by invoking the implementation's entry point, rather than waiting for the node's progress log to queue an
     * entry. Like any choice, its work runs with the choice as its root, so that the flow it begins is attributed
     */
    public static class StartChoice extends Choice
    {
        private static final Verb[] RUN = { Verb.RUN };

        final Node node;
        public final TxnId txnId;
        public final String what;
        final java.util.function.Consumer<Node> task;

        public StartChoice(Node node, TxnId txnId, String what, java.util.function.Consumer<Node> task)
        {
            super(-1);
            this.node = node;
            this.txnId = txnId;
            this.what = what;
            this.task = task;
        }

        @Override public Kind kind() { return Kind.START; }
        @Override public Verb[] verbs() { return RUN; }
        @Override public Node.Id node() { return node.id(); }
        @Override public TxnId txnId() { return txnId; }

        @Override
        void apply(Verb verb)
        {
            task.accept(node);
        }

        @Override
        public String describe()
        {
            return "Start{" + what + ':' + node.id() + ':' + txnId + '}';
        }
    }

    /**
     * A snapshot of the choices available to the director at a given step
     */
    public static class Choices
    {
        public final List<DirectedNetwork.InFlight> messages = new ArrayList<>();
        public final List<DirectedNetwork.AwaitingReply> awaitingReplies = new ArrayList<>();
        public final List<DirectedTimeouts.LocalTimeout> timeouts = new ArrayList<>();
        public final List<ProgressLogChoice> progressLog = new ArrayList<>();
        /** there are timed tasks (other than recurring tasks) that may be run by advancing the clock */
        public boolean canAdvance;
        /**
         * the time (in the simulation's clock) of the next timed work, recurring or not, if any (else
         * {@code Long.MAX_VALUE}), and the time now: a director may advance to recurring work (see {@link #advanceToRecurring})
         */
        public long nextAtMillis = Long.MAX_VALUE, nowMillis;

        public boolean isEmpty()
        {
            return messages.isEmpty() && awaitingReplies.isEmpty() && timeouts.isEmpty() && progressLog.isEmpty();
        }
    }

    final PendingQueue queue;
    final Runnable checkFailures;
    final Map<Node.Id, Node> nodes;
    final DirectedNetwork network;
    final Registry<DirectedTimeouts.LocalTimeout> timeouts;
    final Registry.Sequence sequence;
    final BooleanSupplier isWorkComplete;
    final int maxSteps;
    Director director;
    /** the means to change the cluster's topology (see {@link accord.impl.basic.Cluster.Directed#topologyChanges}) */
    @Nullable TopologyRandomizer topologies;
    @Nullable Perturber perturber;
    final List<Oracle> oracles = new ArrayList<>();
    final List<DecisionListener> decisionListeners = new ArrayList<>();
    /** the number of decisions between each check of the oracles */
    int checkEvery = 25;
    final List<Decision> decisions = new ArrayList<>();
    long step, advances, calls;

    public DirectedSimulation(PendingQueue queue, Runnable checkFailures, Map<Node.Id, Node> nodes, DirectedNetwork network, Registry<DirectedTimeouts.LocalTimeout> timeouts, BooleanSupplier isWorkComplete, int maxSteps)
    {
        this.queue = queue;
        this.checkFailures = checkFailures;
        this.nodes = nodes;
        this.network = network;
        this.timeouts = timeouts;
        this.sequence = timeouts.sequence;
        this.isWorkComplete = isWorkComplete;
        this.maxSteps = maxSteps;
    }

    public void setDirector(Director director)
    {
        this.director = director;
    }

    public void setPerturber(@Nullable Perturber perturber)
    {
        this.perturber = perturber;
    }

    /**
     * Check {@code oracle} every {@link #checkEvery} decisions, and at the end of each run (oracles are checked in
     * the order they are added)
     */
    public void addOracle(Oracle oracle)
    {
        oracles.add(oracle);
    }

    /**
     * if non-null, in-flight messages it holds back are not offered to the director (e.g. a final audit's client
     * request until every other transaction's client has its outcome: {@code -bank-final-audit}); null for every run
     * without such an option
     */
    public @Nullable java.util.function.Predicate<DirectedNetwork.InFlight> heldBack;

    public void checkOracles()
    {
        for (Oracle oracle : oracles)
            oracle.check();
    }

    /**
     * Notify {@code listener} of every decision (listeners are notified in the order they are added)
     */
    public void addDecisionListener(DecisionListener listener)
    {
        decisionListeners.add(listener);
    }

    /**
     * @return the number of calls to the director so far
     */
    public long calls()
    {
        return calls;
    }

    public Map<Node.Id, Node> nodes()
    {
        return nodes;
    }

    public DirectedNetwork network()
    {
        return network;
    }

    public long step()
    {
        return step;
    }

    public boolean isWorkComplete()
    {
        return isWorkComplete.getAsBoolean();
    }

    public List<Decision> decisions()
    {
        return decisions;
    }

    /**
     * Run until the director has nothing more to do and no timed (non-recurring) tasks remain
     */
    public void run()
    {
        run(true);
    }

    /**
     * @param untilWorkComplete if the director has nothing to do but work is incomplete, continue to advance the
     *                          clock while there is recurring work that might yet complete it
     */
    private void run(boolean untilWorkComplete)
    {
        int idleAdvances = 0;
        while (true)
        {
            drainReady();
            Choices choices = collect();
            for (Oracle oracle : oracles)
                oracle.beforeDecision();
            for (DecisionListener listener : decisionListeners)
                listener.beforeDecide(calls);
            Decision decision = director.decide(this, choices);
            if (perturber != null)
            {
                Decision perturbed = perturber.perturb(calls, decision, choices);
                if (perturbed != null)
                {
                    logger.info("Perturbed call {}: {} -> {}", calls, decision, perturbed);
                    decision = perturbed;
                }
            }
            for (DecisionListener listener : decisionListeners)
                listener.onDecision(calls, decision);
            ++calls;
            if (decision == Decision.ADVANCE_TO_RECURRING)
            {
                // the director chose to advance though only recurring work is due (e.g. a one-shot wait scheduled as
                // recurring, such as the test agent's awaitStaleId); bounded as other advances
                Invariants.require(choices.nextAtMillis != Long.MAX_VALUE, "Director requested to advance, but there is nothing to advance to");
                if (++advances > maxSteps)
                    throw new SimulationLimitExceeded("Exceeded " + maxSteps + " clock advances; last decisions: " + lastDecisions(20));
                // one task only: recurring work (e.g. a periodic task every second) would otherwise run on for hours
                process(queue.poll());
                drainReady();
                decisions.add(Decision.advanced(queue.nowInMillis()));
                continue;
            }
            if (decision == null || decision == Decision.ADVANCE)
            {
                if (!choices.canAdvance)
                {
                    if (decision == Decision.ADVANCE)
                        throw new IllegalStateException("Director requested to advance, but there is nothing to advance to");

                    // if work is incomplete, we may be waiting on recurring work (such as a client periodically checking
                    // for the outcome of its transaction); but if the director has nothing to do, and there is no
                    // recurring work either, we have stalled
                    if (!untilWorkComplete || isWorkComplete.getAsBoolean() || queue.nextAtMillis() == Long.MAX_VALUE)
                    {
                        checkOracles();
                        return;
                    }
                    if (++idleAdvances > 20)
                        throw new SimulationLimitExceeded("Exceeded 20 idle clock advances; last decisions: " + lastDecisions(20));
                }
                if (++advances > maxSteps)
                    throw new SimulationLimitExceeded("Exceeded " + maxSteps + " clock advances; last decisions: " + lastDecisions(20));
                advance();
                decisions.add(Decision.advanced(queue.nowInMillis()));
                continue;
            }
            idleAdvances = 0;

            if (++step > maxSteps)
                throw new SimulationLimitExceeded("Exceeded " + maxSteps + " steps; last decisions: " + lastDecisions(20));

            decisions.add(decision);
            if (logger.isTraceEnabled())
                logger.trace("{}: {}", step, decision);
            apply(decision);
            if (!oracles.isEmpty() && step % checkEvery == 0)
            {
                drainReady();
                checkOracles();
            }
        }
    }

    /**
     * Run the director only until there are no messages in flight, e.g. for startup
     */
    public void runUntilQuiescent(Director director)
    {
        Director prev = this.director;
        this.director = (sim, choices) -> choices.messages.isEmpty() ? null : director.decide(sim, choices);
        try { run(false); }
        finally { this.director = prev; }
    }

    public String lastDecisions(int count)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = Math.max(0, decisions.size() - count) ; i < decisions.size() ; ++i)
            sb.append('\n').append(i + 1).append(": ").append(decisions.get(i));
        return sb.toString();
    }

    private void apply(Decision decision)
    {
        Choice choice = decision.choice;
        if (choice instanceof DirectedNetwork.InFlight) Pending.Global.setActiveOrigin(((DirectedNetwork.InFlight) choice).packet);
        else Pending.Global.unsafeSetActiveOrigin(new Origin(choice));
        try
        {
            choice.apply(decision.verb);
        }
        finally
        {
            Pending.Global.clearActiveOrigin();
        }
        checkFailures.run();
    }

    private void drainReady()
    {
        if (hasYieldingTimeout())
            return;
        while (queue.nextAtMillis() <= queue.nowInMillis())
        {
            long before = timeouts.sequence.next;
            process(queue.poll());
            if (timeouts.sequence.next != before && hasYieldingTimeout())
                return;
        }
    }

    private boolean hasYieldingTimeout()
    {
        if (director == null || timeouts.isEmpty())
            return false;
        for (DirectedTimeouts.LocalTimeout timeout : timeouts)
        {
            if (!timeout.yielded && director.shouldYieldOnTimeout(timeout))
                return true;
        }
        return false;
    }

    private static final boolean TRACE_ADVANCE = Boolean.getBoolean("accord.directed.traceAdvance");

    /**
     * Advance the clock, running timed work until something observable happens: either a choice is created
     * (e.g. a message is sent), or we run a non-recurring task. Recurring background tasks (such as periodically
     * notifying timeouts or progress logs, which are no-ops in a directed simulation) are run without consulting the
     * director, as otherwise they may dominate the decisions of a run.
     */
    private void advance()
    {
        long changes = sequence.next;
        int count = 0;
        while (true)
        {
            Pending next = queue.poll();
            if (TRACE_ADVANCE)
                logger.info("Advance to {}: {} (origin {})", queue.nowInMillis(), next, next.origin());
            process(next);
            drainReady();
            if (++count >= MAX_ADVANCES_PER_DECISION || sequence.next != changes || !RecurringPendingRunnable.isRecurring(next) || queue.nextAtMillis() == Long.MAX_VALUE)
                break;
        }
        advances += count - 1;
    }

    private static final int MAX_ADVANCES_PER_DECISION = 10_000;

    private void process(Pending next)
    {
        if (next instanceof Packet)
        {
            // client requests are submitted to the queue directly; route them via the network so that they are directed
            network.submit((Packet) next);
            return;
        }

        Pending.Global.setActiveOrigin(next);
        try
        {
            ((Runnable) next).run();
        }
        finally
        {
            Pending.Global.clearActiveOrigin();
        }
        checkFailures.run();
    }

    private Choices collect()
    {
        Choices choices = new Choices();
        if (heldBack == null) network.inFlight().forEach(choices.messages::add);
        else network.inFlight().forEach(m -> { if (!heldBack.test(m)) choices.messages.add(m); });
        network.awaitingReplies().forEach(choices.awaitingReplies::add);
        for (DirectedTimeouts.LocalTimeout timeout : timeouts)
        {
            timeout.yielded = true;
            choices.timeouts.add(timeout);
        }
        for (Node node : nodes.values())
        {
            for (CommandStore commandStore : node.commandStores().all())
            {
                DefaultProgressLog.ImmutableView view = ((DefaultProgressLog) commandStore.unsafeProgressLog()).immutableView();
                while (view.advance())
                {
                    Long homeAt = view.timerScheduledAt(TxnStateKind.Home);
                    Long waitingAt = view.timerScheduledAt(TxnStateKind.Waiting);
                    if (homeAt != null)
                        choices.progressLog.add(new ProgressLogChoice(node, commandStore, view.txnId(), TxnStateKind.Home, view.homeProgress(), view.homePhase()));
                    if (waitingAt != null)
                        choices.progressLog.add(new ProgressLogChoice(node, commandStore, view.txnId(), TxnStateKind.Waiting, view.waitingProgress(), view.homePhase()));
                }
            }
        }
        // note: hasNonRecurring includes tasks registered but not yet submitted, so we must also check the queue is non-empty
        choices.canAdvance = queue.nextAtMillis() != Long.MAX_VALUE && queue.hasNonRecurring();
        choices.nextAtMillis = queue.nextAtMillis();
        choices.nowMillis = queue.nowInMillis();
        return choices;
    }
}
