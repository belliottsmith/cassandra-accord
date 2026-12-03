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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.messages.RecoverAwait;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.Plan.CoordinatorRole;
import accord.test.impl.directed.Plan.Status;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.DirectedNetwork.isClientPoll;

/**
 * The state of a {@link Scenario} that its director and its steering concerns ({@link LateFastPath},
 * {@link MultiShardWaiting}, {@link RecoverAwaitFanOut}, {@link RecoveryShaping}) share: its plans, the replicas it
 * lags or isolates, the {@link ProtocolModel}, {@link Quorums} and {@link Recoveries}; and the queries about messages
 * and plans they have in common.
 */
class ScenarioState
{
    /** how to handle a message concerning a plan's transaction */
    enum Control { DELIVER, HOLD, DROP, FAIL }

    /** the director's source of randomness, shared with {@link Quorums} (see plans/archive/PLAN-checkpoints-1-17.md, Conventions, refactoring hazards) */
    final RandomSource random;
    final Genome genome;
    final List<Plan> plans = new ArrayList<>();
    /** the client issuing the plans' requests (see {@link Scenario#requests}) */
    Id client;
    final Map<TxnId, Plan> byTxnId = new HashMap<>();
    /**
     * Replicas that receive no messages about lagging transactions until every later transaction has settled, so
     * that later transactions may reach them first: if a later transaction's dependencies are incomplete it may then
     * execute out of order on a lagging replica, which we can detect. Bounded so that quorums remain available.
     */
    final Set<Id> lagging = new TreeSet<>();
    /**
     * Nodes that have crashed or been partitioned after a stopped plan with {@link CoordinatorRole#EXCLUDED} or
     * {@link CoordinatorRole#EXCLUDED_WITH_LEAKED}. Bounded so that {@code lagging.size() + isolatedNodes.size() <= maxFailures}.
     */
    final Set<Id> isolatedNodes = new TreeSet<>();
    int maxFailures;
    /**
     * Set once isolation has been lifted as a last resort to unstall the simulation (see {@code Scenario#heal}):
     * nodes eventually rejoin, so that a stall caused only by isolation is not mistaken for a liveness failure.
     * Once set, nothing is isolated or excluded again.
     */
    boolean healed;
    /** the topology of each epoch, as the scenario applied them (see {@link EpochChanges}) */
    final TreeMap<Long, Topology> topologies = new TreeMap<>();

    final ProtocolModel model = new ProtocolModel();
    final Quorums quorums;
    final Recoveries recoveries;

    /** initialised by {@link Scenario#configure} */
    DirectedSimulation simulation;

    ScenarioState(RandomSource random, Genome genome)
    {
        this.random = random;
        this.genome = genome;
        for (int op = 0 ; op < genome.plans.size() ; ++op)
            plans.add(new Plan(op, genome.plans.get(op)));
        for (Plan plan : plans)
        {
            for (int i = plan.op - 1 ; i >= 0 && plan.previousConflicting == null ; --i)
            {
                if (plan.sharesKey(plans.get(i)))
                    plan.previousConflicting = plans.get(i);
            }
            for (int i = plan.op + 1 ; i < plans.size() && plan.nextConflicting == null ; ++i)
            {
                if (plan.sharesKey(plans.get(i)))
                    plan.nextConflicting = plans.get(i);
            }
        }
        this.quorums = new Quorums(model, lagging, random);
        this.recoveries = new Recoveries(plans, model, !genome.competingRecoveries);
    }

    ScenarioOptions options()
    {
        return genome.options;
    }

    /**
     * @return the label of a plan's transaction ({@code T<op>}), or null if it is not a plan's (see {@link accord.test.impl.directed.schedule.Rounds})
     */
    @Nullable String labelOf(TxnId txnId)
    {
        Plan plan = byTxnId.get(txnId);
        return plan == null ? null : "T" + plan.op;
    }

    /**
     * @return the run's configuration, as a {@link accord.test.impl.directed.schedule.ScheduleDirector} needs it
     */
    accord.test.impl.directed.schedule.ScheduleContext scheduleContext()
    {
        return new accord.test.impl.directed.schedule.ScheduleContext()
        {
            @Override public int txnCount() { return plans.size(); }
            @Override public @Nullable TxnId txnId(int op) { return plans.get(op).txnId; }
            @Override public @Nullable accord.primitives.Txn txn(int op) { return plans.get(op).txn; }
            @Override public int[] keys(int op) { return plans.get(op).keys; }
            @Override public boolean isWrite(int op) { return plans.get(op).isWrite; }
            @Override public int shardOfKey(int op, int keyIndex)
            {
                Plan plan = plans.get(op);
                if (plan.shards == null || keyIndex < 0 || keyIndex >= plan.keys.length) return -1;
                int k = plan.keys[keyIndex];
                accord.api.RoutingKey key = accord.impl.PrefixedIntHashKey.key(0, k, accord.burn.BurnTestBase.hash(k)).toUnseekable();
                for (int i = 0 ; i < plan.shards.size() ; ++i)
                    if (plan.shards.get(i).contains(key)) return i;
                return -1;
            }
            @Override public List<Shard> shards(int op) { List<Shard> shards = plans.get(op).shards; return shards == null ? List.of() : shards; }
            @Override public boolean isComplete(int op) { return plans.get(op).result != null; }
            @Override public java.util.Set<Id> witnesses(int op)
            {
                ProtocolModel.TxnState state = stateOf(plans.get(op));
                java.util.Set<Id> witnesses = new java.util.TreeSet<>();
                if (state == null) return witnesses;
                java.util.Set<Id> replicas = new java.util.TreeSet<>();
                for (Shard shard : shards(op)) replicas.addAll(shard.nodes);
                for (java.util.EnumMap<ProtocolModel.Phase, PhaseState> phases : state.ballots.values())
                {
                    for (PhaseState phase : phases.values())
                    {
                        if (phase.phase == ProtocolModel.Phase.OTHER) continue;
                        witnesses.addAll(phase.delivered);
                        if (!phase.sent.isEmpty() && replicas.contains(phase.coordinator())) witnesses.add(phase.coordinator());
                    }
                }
                return witnesses;
            }
            @Override public Id coordinator(int op) { return plans.get(op).coordinatorNode; }
            @Override public boolean notifyClient(int op, java.util.function.Predicate<Id> reachable) { return ScenarioState.this.notifyClient(op, reachable); }
            @Override public boolean giveUpIfUnknown(int op, java.util.function.Predicate<Id> reachable) { return ScenarioState.this.giveUpIfUnknown(op, reachable); }
            @Override public List<Shard> keyShards()
            {
                Topology topology = topologies.firstEntry().getValue();
                List<Shard> shards = new ArrayList<>();
                for (accord.api.RoutingKey key : EpochChanges.keys(genome.keyCount))
                {
                    Shard shard = topology.forKey(key);
                    if (shard != null && !shards.contains(shard))
                        shards.add(shard);
                }
                return shards;
            }
            @Override public double maxRunCpuSeconds() { return options().maxRunCpuSeconds; }
            @Override public @Nullable accord.primitives.FullRoute<?> route(int op)
            {
                TxnId txnId = plans.get(op).txnId;
                if (txnId == null)
                    return null;
                for (Id id : new java.util.TreeSet<>(simulation.nodes().keySet()))
                {
                    accord.local.Command command = LocalCommands.find(simulation.nodes().get(id), txnId, c -> accord.primitives.Route.isFullRoute(c.route()));
                    if (command != null)
                        return accord.primitives.Route.castToFullRoute(command.route());
                }
                return null;
            }
            @Override public @Nullable String vote(int op, Id node) { Plan.Vote vote = plans.get(op).votes.get(node); return vote == null || vote == Plan.Vote.ACCEPT ? null : vote.name(); }
        };
    }

    /**
     * Tell a plan's client the outcome of its transaction from a reachable replica that knows it (invalidated, or
     * applied with its result), as a client polling other nodes would learn it
     * @return true if the client was told
     */
    boolean notifyClient(int op, java.util.function.Predicate<Id> reachable)
    {
        Plan plan = plans.get(op);
        if (plan.txnId == null || plan.result != null || client == null)
            return false;
        for (accord.local.Node node : simulation.nodes().values())
        {
            if (!reachable.test(node.id()))
                continue;
            accord.local.Command command = LocalCommands.find(node, plan.txnId, c -> c.saveStatus().is(accord.primitives.Status.Invalidated)
                                                                                     || (c.saveStatus().hasBeen(accord.primitives.Status.Applied) && c.result() instanceof accord.impl.list.ListResult));
            if (command == null)
                continue;
            accord.impl.list.ListResult reply;
            if (command.saveStatus().is(accord.primitives.Status.Invalidated))
            {
                reply = accord.impl.list.ListResult.invalidated(client, op, plan.txnId);
            }
            else
            {
                accord.impl.list.ListResult result = (accord.impl.list.ListResult) command.result();
                reply = new accord.impl.list.ListResult(accord.impl.list.ListResult.Status.RecoveryApplied, client, op, plan.txnId, result.readKeys, result.responseKeys, result.read, result.update);
            }
            accord.impl.basic.Pending.Global.unsafeSetActiveOrigin(DirectedSimulation.Origin.DIRECTOR);
            try { simulation.network().replyToClient(node.id(), client, op, reply); }
            finally { accord.impl.basic.Pending.Global.clearActiveOrigin(); }
            return true;
        }
        return false;
    }

    /**
     * Tell a plan's client its transaction is lost, if it has been issued but no reachable node knows its definition
     * or outcome (e.g. only its isolated coordinator does, and other replicas know of it only as a dependency, or by an
     * invalidation's promise), so that no reachable node can ever complete it
     * @return true if the client was told
     */
    boolean giveUpIfUnknown(int op, java.util.function.Predicate<Id> reachable)
    {
        Plan plan = plans.get(op);
        if (plan.txnId == null || plan.result != null || client == null)
            return false;
        for (accord.local.Node node : simulation.nodes().values())
        {
            if (reachable.test(node.id()) && LocalCommands.find(node, plan.txnId, c -> c.saveStatus().known.isDefinitionKnown()
                                                                                       || c.saveStatus().known.outcome().isOrWasApply()
                                                                                       || c.saveStatus().is(accord.primitives.Status.Invalidated)
                                                                                       || c.saveStatus().is(accord.primitives.Status.Truncated)) != null)
                return false;
        }
        accord.impl.basic.Pending.Global.unsafeSetActiveOrigin(DirectedSimulation.Origin.DIRECTOR);
        try { simulation.network().replyToClient(plan.txnId.node, client, op, accord.impl.list.ListResult.lost(client, op, plan.txnId)); }
        finally { accord.impl.basic.Pending.Global.clearActiveOrigin(); }
        return true;
    }

    /**
     * @return the label of the first plan the node coordinates, or null if none
     */
    @Nullable String coordinatorLabelOf(Id node)
    {
        for (Plan plan : plans)
        {
            if (node.equals(plan.coordinatorNode))
                return "T" + plan.op;
        }
        return null;
    }

    @Nullable Plan planFor(InFlight message)
    {
        if (message.message() instanceof RecoverAwait)
            return byTxnId.get(((RecoverAwait) message.message()).recoverId);
        TxnId txnId = message.txnId();
        if (txnId == null)
        {
            PhaseState state = model.stateOf(message);
            if (state == null)
                return null;
            txnId = state.txnId;
        }
        return byTxnId.get(txnId);
    }

    /**
     * @return the model's state of the plan's transaction, or null if it has not been issued or has no messages
     */
    @Nullable ProtocolModel.TxnState stateOf(Plan plan)
    {
        return plan.txnId == null ? null : model.get(plan.txnId);
    }

    @Nullable Plan planForOrClient(InFlight message)
    {
        return message.isFromClient() ? plans.get((int) message.packet.requestId) : planFor(message);
    }

    /**
     * @return true if the message was sent by, or is a reply to, the transaction's original coordinator (in its original ballot)
     */
    boolean isOriginal(Plan plan, InFlight message)
    {
        Id coordinator = plan.txnId.node;
        PhaseState state = model.stateOf(message);
        if (state == null || !state.ballot.equals(Ballot.ZERO))
            return false;
        return message.isReply() ? message.dst().equals(coordinator) : message.src().equals(coordinator);
    }

    /**
     * @return the topology of the given epoch (or the latest, if we do not know it)
     */
    Topology topology(long epoch)
    {
        Topology topology = topologies.get(epoch);
        if (topology == null)
            topology = topologies.lastEntry().getValue();
        return topology;
    }

    boolean isExcluded(@Nullable Plan plan, Id node)
    {
        if (healed)
            return false;
        if (isolatedNodes.contains(node))
            return true;
        if (plan == null || !plan.isExcluded(node))
            return false;
        int extra = node.equals(plan.txnId.node) ? 1 : 1 + plan.isolated.size();
        return isolatedNodes.size() + extra <= maxFailures;
    }

    boolean hasInFlightMessages(Plan plan)
    {
        return anyInFlightFor(plan, ignore -> true);
    }

    /**
     * @return true if any message concerning the plan's transaction (other than a client poll) satisfies {@code test}
     */
    boolean anyInFlightFor(Plan plan, Predicate<InFlight> test)
    {
        for (InFlight message : simulation.network().inFlight())
        {
            if (planFor(message) == plan && !isClientPollTraffic(message) && test.test(message))
                return true;
        }
        return false;
    }

    /**
     * @return true if the message is a client polling for the outcome of its transaction, or the reply to such a poll
     *         (see {@link DirectedNetwork.AwaitingReply#isClientPoll})
     */
    boolean isClientPollTraffic(InFlight message)
    {
        return isClientPoll(message.awaiting()) || (message.isReply() && isClientPoll(simulation.network().awaitingFor(message)));
    }

    /**
     * @return true if a message concerning the plan's transaction is in flight from {@code node}, or replying to it
     */
    boolean hasInFlightMessagesFor(Plan plan, Id node)
    {
        return anyInFlightFor(plan, m -> m.isReply() ? node.equals(m.dst()) : node.equals(m.src()));
    }

    /**
     * Decide what to do with a message of the original coordinator's protocol, once it is stopping or stopped:
     * allow the coordinator to receive the replies of its controlled phase (so that e.g. LocalExecute runs on the
     * coordinator when a minimal quorum of PreAccept or Accept succeeded), and fail any excess Accept requests when
     * denying the fast quorum medium path; then leak up to plan.leak messages of the next phase
     */
    /**
     * @return FAIL if the message permits it (i.e. reporting the failure to the sender's callback), else DROP
     */
    static Control failOrDrop(InFlight message)
    {
        return message.permits(FAIL) ? Control.FAIL : Control.DROP;
    }

    boolean hasFinishedBeginRecovery(Plan plan)
    {
        if (plan.txnId == null)
            return true;
        ProtocolModel.TxnState state = stateOf(plan);
        if (state == null)
            return false;
        return state.hasRecoveryPassedBegin()
               || recoveries.isAwaiting(plan.txnId);
    }

    /**
     * @return true if the message is about a lagging transaction, and destined for a lagging replica, and some later
     *         transaction has not yet settled
     */
    boolean isLagged(Plan plan, InFlight message)
    {
        if (!plan.lags || !lagging.contains(message.dst()) || message.src().equals(message.dst()) || plan.recoveringFrom.contains(message.dst()))
            return false;
        int unavailable = isolatedNodes.size() + (plan.txnId != null && !isolatedNodes.contains(plan.txnId.node) && isExcluded(plan, plan.txnId.node) ? 1 : 0);
        if (lagging.size() + unavailable > maxFailures)
            return false;

        // later transactions need only be decided (and so able to execute on the lagging replica), not complete,
        // as otherwise they may themselves wait on the lagging transaction (e.g. if reading from the lagging replica)
        for (int i = plan.op + 1 ; i < plans.size() ; ++i)
        {
            if (!isDecidedForLag(plan, plans.get(i)))
                return true;
        }
        return false;
    }

    boolean isDecidedForLag(Plan plan, Plan later)
    {
        if (!later.isAtLeast(Status.SETTLED))
            return false;
        if (plan.stop || !later.stop || later.status == Status.COMPLETE || later.result != null)
            return true;
        return hasFinishedBeginRecovery(later);
    }
}
