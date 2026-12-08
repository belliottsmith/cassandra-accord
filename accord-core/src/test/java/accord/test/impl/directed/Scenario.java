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
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.AsyncExecutor;
import accord.api.BranchEventListener.Branch;
import accord.api.Key;
import accord.api.ProtocolModifiers;
import accord.burn.BurnTestBase;
import accord.impl.MessageListener;
import accord.impl.PrefixedIntHashKey;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.impl.basic.Packet;
import accord.impl.basic.Pending;
import accord.impl.list.ListAgent;
import accord.impl.list.ListQuery;
import accord.impl.list.ListRead;
import accord.impl.list.ListRequest;
import accord.impl.list.ListResult;
import accord.impl.list.ListUpdate;
import accord.impl.progresslog.Progress;
import accord.impl.progresslog.TxnStateKind;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.durability.DurabilityService;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.Keys;
import accord.primitives.Participants;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.DirectedSimulation.ProgressLogChoice;
import accord.test.impl.directed.Plan.CoordinatorOverlap;
import accord.test.impl.directed.Plan.CoordinatorRole;
import accord.test.impl.directed.Plan.Gate;
import accord.test.impl.directed.Plan.Shape;
import accord.test.impl.directed.Plan.Status;
import accord.test.impl.directed.Plan.Target;
import accord.test.impl.directed.Plan.TxnIdOrder;
import accord.test.impl.directed.Plan.Vote;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.DROP;
import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.RUN;
import static accord.test.impl.directed.Choice.Verb.TIMEOUT;
import static accord.test.impl.directed.DirectedNetwork.isClientPoll;
import static accord.test.impl.directed.Plan.controlPhaseOf;
import static accord.test.impl.directed.Plan.isCoordinationPhase;

/**
 * A small set of transactions, each with a {@link Plan} for how its coordination should proceed (described by a
 * {@link Genome}), and a {@link DirectedSimulation.Director} that steers the simulation to carry out these plans.
 *
 * A plan may control one phase of the original coordinator's protocol, delivering its requests to only the replicas
 * chosen by {@link Quorums}, and may then stop the coordinator (optionally leaking part of its next phase, and
 * isolating it). Recovery of a stopped plan is initiated deliberately (by running the progress log for the
 * transaction's home shard on a replica other than the coordinator) once some number of later transactions have
 * settled (see {@link Recoveries}), so that we may create patterns in the relationships between recovered and
 * successful transactions. Plans may also gate their phases on other plans' progress, lag some replicas, and choose
 * replicas' votes.
 *
 * Particular kinds of plan, and of recovery, are steered by:
 * <ul>
 *   <li>{@link RecoveryShaping}: the order of recovery rounds, relative to the replicas that witnessed the plan (or a
 *       conflicting plan), and where the first of competing recoveries stops;</li>
 *   <li>{@link LateFastPath}: a privileged coordinator's held final PreAcceptOk, and its fast path commit racing recovery;</li>
 *   <li>{@link RecoverAwaitFanOut}: recoveries awaiting the decision of another transaction;</li>
 *   <li>{@link MultiShardWaiting}: a multi-shard plan invalidated via a non-home shard's Waiting progress log.</li>
 * </ul>
 * These share the scenario's state and queries ({@link ScenarioState}). See {@link #decide} and {@link #control} for
 * the order in which they apply.
 *
 * All other messages are delivered in a random order, and the progress log is otherwise permitted to run only
 * if the simulation would otherwise stall ({@link #unstall}).
 *
 * The scenario also maintains the oracles that are specific to a directed simulation ({@link ChosenValues}), and
 * summarises each run for search ({@link RunReport}, {@link RunOutcome}, {@link AbstractStates}).
 */
public class Scenario extends ScenarioState implements DirectedNetwork.Listener, DirectedSimulation.Director
{
    private static final Logger logger = LoggerFactory.getLogger(Scenario.class);
    private static final Logger DIAG = LoggerFactory.getLogger("accord.test.impl.directed.EpochDiag");

    /** the gap (in hlc units) to propose for {@link Vote#BUMP_FAR} */
    static final long BUMP_FAR_DELTA = 1_000_000;

    /**
     * If no plan has changed status and no client has received a reply in this many decisions, we consider the
     * simulation stalled even if there are messages to deliver (e.g. a replica may poll indefinitely without progress)
     */
    static final int STALL_DECISIONS = 200;
    /**
     * as {@link #STALL_DECISIONS}, while a plan awaits a step of a topology change (see {@link TopologySteps#isAwaitingStep}),
     * as the change's own traffic (e.g. becoming ready: a visibility sync point per command store) is not progress of any plan
     */
    static final int STEP_STALL_DECISIONS = 2000;
    /** the furthest ahead recurring work may be for the director to advance to it while a plan awaits a step (see {@link TopologySteps}) */
    static final long MAX_RECURRING_ADVANCE_MILLIS = 60_000;
    /** the most times per run the director advances to recurring work (see {@link #MAX_RECURRING_ADVANCE_MILLIS}) */
    static final int MAX_RECURRING_ADVANCES = 1000;
    private int recurringAdvances;

    /**
     * Requests that are repeated more than this many times (between the same nodes, for the same transaction)
     * without any progress are treated as polling, and are not delivered until there is progress; if nothing else
     * is deliverable we will then unstall, i.e. we treat polling without progress as equivalent to being idle.
     */
    static final int MAX_POLLS = 4;

    /**
     * The number of times per run we may lift the throttle on polls (see {@link #MAX_POLLS}) when there is nothing
     * else to do: the state a poll awaits may have changed without any plan transitioning (e.g. a recovery decided),
     * so a throttled poll may now succeed; but we bound how often, as polling may also be genuinely pointless
     */
    static final int MAX_THROTTLE_RELEASES = 8;

    /** the number of stalls (see {@link #STALL_DECISIONS}) after which we lift isolation (see {@link #heal}) */
    static final int HEAL_AFTER_STALLS = 3;
    /** diagnostics: log each plan's transaction at every replica whenever it changes (-Daccord.directed.traceStates=true) */
    static final boolean TRACE_STATES = Boolean.getBoolean("accord.directed.traceStates");
    private final Map<TxnId, String> tracedStates = new HashMap<>();

    private void traceStates(DirectedSimulation simulation)
    {
        for (Plan plan : plans)
        {
            if (plan.txnId == null)
                continue;
            String state = LocalCommands.describe(simulation.nodes().values(), plan.txnId).replaceAll("\\n\\t\\d+ coordinating [^\\n]*", "");
            if (!state.equals(tracedStates.put(plan.txnId, state)))
                logger.info("State of {} before decision {}:{}", plan.txnId, simulation.calls() + 1, state);
        }
    }

    /** diagnostics: describe every plan's transaction at every replica in the run report (-Daccord.directed.describeAll=true) */
    static final boolean DESCRIBE_ALL = Boolean.getBoolean("accord.directed.describeAll");

    /** if true, record the abstract protocol state at each decision step (see {@link AbstractStates}) */
    final boolean trackStates;
    /** see {@link DirectedBurn.Result#hashDecisions} */
    boolean hashDecisions = true;

    final BenignDirector benign;
    final LateFastPath lateFastPath = new LateFastPath(this);
    final EpochSteps topologySteps = new EpochSteps(this);
    final MultiShardWaiting multiShardWaiting = new MultiShardWaiting(this);
    final RecoverAwaitFanOut recoverAwaitFanOut = new RecoverAwaitFanOut(this);
    final RecoveryShaping recoveryShaping = new RecoveryShaping(this, lateFastPath, multiShardWaiting);
    final DiscardedDeps discardedDeps = new DiscardedDeps();
    /** in runs with epoch changes (whose bootstraps query max conflicts), see {@link MaxConflictOracle} */
    @Nullable MaxConflictOracle maxConflicts;
    /** with {@link ScenarioOptions#arrivalFeatures}, the run's arrival features */
    @Nullable ArrivalFeatures arrivals;

    /* initialised by configure */
    ChosenValues chosen;
    /** if enabled ({@link ScenarioOptions#conformance}), the recovery conformance oracle */
    @Nullable RecoveryConformance conformance;
    RunFeatures runFeatures;
    @Nullable AbstractStates states;

    /** the decision at which each transaction's protocol phases (by original coordinator, or recovery) were first sent */
    final Map<String, Long> events = new HashMap<>();
    /** the summary of the run, available once reported (see {@link #report}) */
    final RunReport report = new RunReport();
    final OracleStats stats;

    /** the step at which we last made progress (see {@link #STALL_DECISIONS}) */
    long progressAt;
    /** the number of times each request has been delivered since we last made progress (see {@link #MAX_POLLS}) */
    final Map<List<Object>, Integer> polls = new HashMap<>();
    int throttled, throttleReleases;
    /** whether the genome's epoch change has been attempted, and its outcome (see {@link #maybeChangeEpoch}) */
    boolean epochChanged, secondEpochChanged;
    @Nullable String epochChange, secondEpochChange;
    /** the number of decisions we were forced to take to unstall the simulation, by reason */
    final Map<String, Integer> forcedDecisions = new TreeMap<>();

    /** the plan whose TxnId is currently being issued (see {@link #uniqueTimesPolicy}) */
    @Nullable Plan nextTxnIdPlan;
    long logicalClock;

    long startCpuNanos = -1;
    /** the bank workload's oracle (-bank, Track R Part F): null without bank operations */
    @Nullable BankOracle bank;

    private @Nullable BankOracle bankOracle()
    {
        if (bank == null && plans.stream().anyMatch(p -> p.bank != Genome.Bank.NONE))
            bank = new BankOracle(genome.keyCount);
        return bank;
    }

    /**
     * @param random the director's source of randomness
     * @param stats to count what the oracles examine
     * @param trackStates whether to record the abstract protocol state at each decision step (see {@link AbstractStates})
     */
    Scenario(RandomSource random, Genome genome, OracleStats stats, boolean trackStates)
    {
        super(random, genome);
        this.stats = stats;
        this.trackStates = trackStates;
        this.benign = new BenignDirector(random);
    }

    /*
     * Setup
     */

    /**
     * Generate the client requests for each plan
     */
    public List<Packet> requests(MessageListener listener, Function<? super CommandStore, AsyncExecutor> executor, List<Id> clients, List<Id> nodes, int[] allKeys, BiFunction<Node, Txn, TxnId> txnIdGenerator)
    {
        List<Packet> packets = new ArrayList<>();
        int[] updateCounters = new int[allKeys.length];
        Id client = clients.get(0);
        // the bank workload's oracle (-bank, Track R Part F), if any transaction is a bank operation
        bankOracle();
        this.client = client;
        for (Plan plan : plans)
        {
            plan.coordinatorNode = chooseCoordinator(plan, nodes);
            int op = plan.op;
            Txn.Kind kind = plan.isWrite ? Txn.Kind.Write : Txn.Kind.Read;
            TreeSet<Key> keys = new TreeSet<>();
            ListUpdate update = plan.isWrite ? new ListUpdate(executor, plan.blindWrite) : null;
            int[] values = new int[plan.keys.length];
            for (int i = 0 ; i < plan.keys.length ; ++i)
            {
                int k = plan.keys[i];
                PrefixedIntHashKey.Key key = PrefixedIntHashKey.key(0, k, BurnTestBase.hash(k));
                keys.add(key);
                if (update != null)
                    update.put(key, values[i] = ++updateCounters[k]);
            }
            if (plan.bank == Genome.Bank.TRANSFER && bank != null)
                bank.registerTransfer(op, plan.keys, values);
            Keys readKeys = plan.isWrite && !plan.readsWrites ? Keys.EMPTY : new Keys(keys);
            // (a blind write reads nothing at all: Track A R52)
            Keys internalReadKeys = plan.blindWrite ? Keys.EMPTY : new Keys(keys);
            Function<Node, Txn> txnGenerator = n -> {
                ListRead read = new ListRead(executor, false, readKeys, internalReadKeys);
                ListQuery query = new ListQuery(client, op, false);
                return new Txn.InMemory(kind, new Keys(keys), read, query, update);
            };
            BiFunction<Node, Txn, TxnId> recordTxnId = (n, txn) -> {
                nextTxnIdPlan = plan;
                TxnId txnId;
                try { txnId = txnIdGenerator.apply(n, txn); }
                finally { nextTxnIdPlan = null; }
                onTxnId(plan, txnId, txn, n);
                return txnId;
            };
            packets.add(new Packet(client, plan.coordinatorNode, Long.MAX_VALUE, op, new ListRequest("directed", txnGenerator, recordTxnId, listener)));
        }
        return packets;
    }

    /**
     * The schedule director's configuration genes (Track A, R's proposal 8; see
     * {@code accord.test.impl.directed.schedule.ScheduleConfig}): if set, they choose each transaction's coordinator and
     * its injected votes instead of the genome's. Null (always, for Scenario's own director): Scenario's behaviour.
     */
    public interface ConfigOverride
    {
        /** @param coordinators the coordinators chosen so far, by op (null for those not yet chosen) */
        Id coordinator(int op, int[] keys, int previousConflicting, Id[] coordinators, List<Id> nodes);
        /** @return the injected votes of the transaction's replicas, or null for none */
        @Nullable Map<Id, Plan.Vote> votes(int op, List<Shard> shards, Id coordinator, Id[] coordinators);
    }

    public @Nullable ConfigOverride configOverride;

    private Id[] coordinatorsSoFar()
    {
        Id[] coordinators = new Id[plans.size()];
        for (Plan plan : plans) coordinators[plan.op] = plan.coordinatorNode;
        return coordinators;
    }

    private Id chooseCoordinator(Plan plan, List<Id> nodes)
    {
        if (configOverride != null)
            return configOverride.coordinator(plan.op, plan.keys, plan.previousConflicting == null ? -1 : plan.previousConflicting.op, coordinatorsSoFar(), nodes);
        Id node = nodes.get(plan.coordinatorIndex % nodes.size());
        Plan prev = plan.previousConflicting;
        if (prev == null || prev.coordinatorNode == null)
            return node;

        boolean avoidPrev = plan.coordinatorOverlap == CoordinatorOverlap.EXCLUDE_PREV_COORDINATOR
                            || plan.quorumOverlap.avoidsCoordinator()
                            || (prev.stop && prev.coordinatorRole.isExcluded());
        if (nodes.size() > 1 && node.equals(prev.coordinatorNode) && avoidPrev)
            return nodes.get((plan.coordinatorIndex + 1) % nodes.size());

        if (!avoidPrev && plan.coordinatorOverlap == CoordinatorOverlap.INCLUDE_PREV_COORDINATOR)
            return prev.coordinatorNode;

        return node;
    }

    private void onTxnId(Plan plan, TxnId txnId, Txn txn, Node coordinator)
    {
        plan.txnId = txnId;
        plan.txn = txn;
        plan.shards = shards(topologies.isEmpty() ? coordinator.topology().current() : topology(txnId.epoch()), (Keys) txn.keys());
        if (bank != null && plan.bank == Genome.Bank.TRANSFER)
            BankOracle.transferShards(plan.shards.size());
        byTxnId.put(txnId, plan);
        if (runFeatures != null)
            runFeatures.label(txnId, "T" + plan.op);
        chooseVotes(plan, coordinator);
    }

    private static List<Shard> shards(Topology topology, Keys keys)
    {
        List<Shard> shards = new ArrayList<>();
        for (Key key : keys)
        {
            for (Shard shard : topology.shards())
            {
                if (shard.contains(key.toUnseekable()) && !shards.contains(shard))
                    shards.add(shard);
            }
        }
        return shards;
    }

    /**
     * Issue TxnIds in the order the plans are submitted (or inverted, for {@link TxnIdOrder#INVERTED}), with a
     * logical clock shared by every node; other timestamps are issued as close to their lower bound as possible.
     */
    public DirectedUniqueTimes.Policy uniqueTimesPolicy()
    {
        return (node, kind, greaterThan, minimum) -> {
            if (kind != DirectedUniqueTimes.Kind.NOW)
                return minimum;
            Plan plan = nextTxnIdPlan;
            if (plan != null && plan.op > 0 && plan.txnIdOrder == TxnIdOrder.INVERTED)
            {
                Plan prev = plans.get(plan.op - 1);
                if (prev.txnId != null && prev.txnId.hlc() - 10 >= minimum)
                    return prev.txnId.hlc() - 10;
            }
            long step = plan != null ? 100 : 1;
            long result = Math.max(minimum, logicalClock + step);
            logicalClock = result;
            return result;
        };
    }

    /**
     * Choose (and enact) the PreAccept votes of some replicas, before the coordinator sends its PreAccept round.
     * We do so on issuing the TxnId (which precedes even the coordinator's own vote).
     */
    private void chooseVotes(Plan plan, Node coordinator)
    {
        if (configOverride != null)
        {
            Map<Id, Vote> votes = configOverride.votes(plan.op, plan.shards, coordinator.id(), coordinatorsSoFar());
            if (votes == null || votes.isEmpty())
                return;
            plan.votes.putAll(votes);
            injectVotes(plan);
            return;
        }
        if (plan.voteGenes == null)
            return;
        if (plan.stop && plan.phase == Phase.PRE_ACCEPT && (plan.target == Target.FAST || plan.shape == Shape.SINGLE || plan.holdsFinalPreAcceptReply()))
            return;

        TreeSet<Id> replicas = new TreeSet<>();
        for (Shard shard : plan.shards)
            replicas.addAll(shard.nodes);

        // prefer the coordinator, and avoid the coordinator of a successor that wants a disjoint quorum
        List<Id> candidates = new ArrayList<>();
        Plan next = plan.nextConflicting;
        Id avoidCoordinator = next != null && next.quorumOverlap.avoidsCoordinator() ? next.coordinatorNode : null;
        if (replicas.contains(coordinator.id()) && !coordinator.id().equals(avoidCoordinator))
            candidates.add(coordinator.id());
        for (Id id : replicas)
        {
            if (!id.equals(avoidCoordinator) && !candidates.contains(id))
                candidates.add(id);
        }
        if (candidates.isEmpty())
            candidates.addAll(replicas);
        if (plan.voteGenes.byRole(genome.options.voteRoleChance))
        {
            List<Id> all = new ArrayList<>(replicas);
            plan.votes.putAll(plan.voteGenes.resolveByRole(all, role -> {
                List<Id> of = new ArrayList<>();
                for (Id id : all)
                {
                    boolean elector = false;
                    for (Shard shard : plan.shards)
                        if (shard.contains(id) && shard.isInFastPath(id)) elector = true;
                    boolean otherCoordinator = false;
                    for (Plan other : plans)
                        if (other != plan && id.equals(other.coordinatorNode) && !id.equals(coordinator.id())) otherCoordinator = true;
                    switch (role)
                    {
                        default: throw new AssertionError();
                        case OWN_COORDINATOR: if (id.equals(coordinator.id())) of.add(id); break;
                        case OTHER_COORDINATOR: if (otherCoordinator) of.add(id); break;
                        case ELECTOR: if (elector) of.add(id); break;
                        case NON_ELECTOR: if (!elector) of.add(id); break;
                        case ANY: of.add(id); break;
                    }
                }
                return of;
            }));
        }
        else
        {
            plan.votes.putAll(plan.voteGenes.resolve(candidates));
        }
        injectVotes(plan);
    }

    /** enact the plan's votes at its replicas */
    private void injectVotes(Plan plan)
    {
        TxnId txnId = plan.txnId;
        Participants<?> participants = plan.txn.keys().toParticipants();
        for (Map.Entry<Id, Vote> e : plan.votes.entrySet())
        {
            Timestamp conflict = Timestamp.NONE, reject = Timestamp.NONE;
            switch (e.getValue())
            {
                default: throw new AssertionError();
                case BUMP: conflict = Timestamp.fromValues(txnId.epoch(), txnId.hlc() + 1, e.getKey()); break;
                case BUMP_FAR: conflict = Timestamp.fromValues(txnId.epoch(), txnId.hlc() + BUMP_FAR_DELTA, e.getKey()); break;
                case REJECT: reject = Timestamp.fromValues(txnId.epoch(), txnId.hlc() + 1, e.getKey()); break;
            }
            for (DelayedCommandStore store : LocalCommands.stores(simulation.nodes().get(e.getKey())))
                store.unsafeInjectMaxConflict(participants, txnId.epoch(), conflict, reject);
        }
        if (logger.isDebugEnabled())
            logger.debug("Votes for {}: {}", plan, plan.votes);
    }

    /**
     * Take control of the simulation once the cluster has started
     */
    public void configure(DirectedSimulation simulation)
    {
        discardedDeps.start();
        Topology topology = simulation.nodes().values().iterator().next().topology().current();
        topologies.put(topology.epoch(), topology);
        maxFailures = Integer.MAX_VALUE;
        for (Shard shard : topology.shards())
            maxFailures = Math.min(maxFailures, shard.maxFailures);
        List<Id> nodes = new ArrayList<>(simulation.nodes().keySet());
        for (int i = 0 ; i < genome.lagging.length && lagging.size() < maxFailures ; ++i)
            lagging.add(nodes.get(genome.lagging[i] % nodes.size()));
        for (Plan plan : plans)
            plan.lags = !lagging.isEmpty() && plan.wantsToLag;

        this.simulation = simulation;
        this.chosen = new ChosenValues(model, simulation.nodes(), this::topology, stats);
        if (hasEpochOrders())
            topologySteps.init(index -> index == 0 ? epochChanged : secondEpochChanged);
        this.runFeatures = new RunFeatures(simulation::calls, this::onBranch);
        this.runFeatures.start();
        if (DESCRIBE_ACTIVATION)
            this.runFeatures.onFirstActivation = () -> activationState = ActivationState.snapshot(simulation.nodes().values(), model, plans, margins);
        if (trackStates)
            this.states = new AbstractStates(plans, model, simulation.nodes().values(), this::planFor);
        simulation.addOracle(chosen);
        if (bankOracle() != null)
        {
            simulation.addOracle(bank);
            simulation.network().addListener(bank);
            Plan last = plans.get(plans.size() - 1);
            if (last.finalAudit)
            {
                bank.finalOp = last.op;
                simulation.heldBack = m -> m.isFromClient() && m.packet.requestId == last.op && !bank.othersReplied(plans.size());
            }
        }
        if (genome.options.conformance)
        {
            conformance = new RecoveryConformance(model, simulation.network(), simulation.nodes(), this::topology, topologies::size, stats);
            conformance.caseFeatures = genome.options.caseFeatures;
            conformance.hard = genome.options.hardOracles;
            conformance.depsPlusNoMediumPath = genome.options.depsPlusNoMediumPath;
            simulation.addOracle(conformance);
            ListAgent.testLocalDeliveries = conformance;
        }
        if (genome.options.hardOracles)
        {
            for (Oracle oracle : simulation.oracles)
                if (oracle instanceof ReplicaAgreement) ((ReplicaAgreement) oracle).checkRejected = false;
        }
        // (fault-motivated: written for the epoch faults, so off with -hard-oracles; see RecoveryConformance.Provenance)
        if (genome.epochChange != null && !genome.options.hardOracles)
        {
            maxConflicts = new MaxConflictOracle(simulation.nodes(), EpochChanges.keys(genome.keyCount), topologies::values, simulation::calls);
            maxConflicts.start();
            simulation.addOracle(maxConflicts);
        }
        // listeners are notified in order: the model first, as the others consult it
        simulation.network().addListener(model);
        // passive (it only observes, after the model it consults): see DecisionMargins
        if (DESCRIBE_ACTIVATION || DecisionMargins.ENABLED)
        {
            margins = new DecisionMargins(model, plans, simulation::calls);
            simulation.network().addListener(margins);
        }
        if (genome.options.arrivalFeatures)
        {
            arrivals = new ArrivalFeatures(model, simulation.nodes(), this::labelOf, () -> {
                List<TxnId> txnIds = new ArrayList<>(plans.size());
                for (Plan plan : plans)
                    if (plan.txnId != null) txnIds.add(plan.txnId);
                return txnIds;
            }, simulation::calls);
            simulation.network().addListener(arrivals);
        }
        simulation.network().addListener(chosen);
        if (conformance != null)
            simulation.network().addListener(conformance);
        simulation.network().addListener(this);
        simulation.setDirector(this);
        logger.info("Plans (lagging replicas {}):\n{}", lagging, plans.stream().map(Plan::toString).collect(Collectors.joining("\n")));
    }

    List<AbstractStates.Step> stepStates()
    {
        return states == null ? List.of() : states.steps;
    }

    /*
     * Reporting
     */

    /**
     * Summarise the run (whether or not it succeeded) into {@link #report}, and log its outcome
     */
    /** whether to describe the protocol state at the run's first fault activation (see {@link ActivationState}) */
    static final boolean DESCRIBE_ACTIVATION = Boolean.getBoolean("accord.directed.activationState");
    /** if {@link #DESCRIBE_ACTIVATION}, the state at the first activation, once it happened */
    @Nullable Set<String> activationState;
    /** with {@link #DESCRIBE_ACTIVATION} or {@link DecisionMargins#ENABLED}, the margins of the run's decisions */
    @Nullable DecisionMargins margins;

    /** whether to diagnose latent missing dependencies at the end of each run (see {@link ReplicaAgreement#latentMissingDeps}) */
    static final boolean DIAGNOSE_LATENT_DEPS = Boolean.getBoolean("accord.directed.latentDeps");

    public void report()
    {
        if (DIAGNOSE_LATENT_DEPS && simulation != null && chosen != null)
        {
            List<String> latent = new ReplicaAgreement(simulation.nodes().values(), new OracleStats()).latentMissingDeps(chosen::possiblyChosen);
            stats.latentDeps = latent.size();
            stats.latentDepsExample = latent.isEmpty() ? null : latent.get(0);
        }
        if (simulation != null && chosen != null)
            report.summarise(plans, model, chosen, simulation.nodes().values(), runFeatures.firstAt, events, simulation.calls());
        if (simulation != null && arrivals != null)
        {
            Map<String, Long> features = new LinkedHashMap<>(report.features);
            arrivals.addTo(features, simulation.calls());
            report.features = features;
        }
        if (runFeatures != null)
            runFeatures.stop();
        if (conformance != null)
            ListAgent.testLocalDeliveries = accord.api.ReplicaEventListener.NOOP;
        discardedDeps.stop();
        if (maxConflicts != null)
            maxConflicts.stop();

        List<Decision> decisions = simulation == null ? List.of() : simulation.decisions();
        if (hashDecisions)
        {
            report.hash(decisions);
            logger.info("Decisions: {} (hash {}) {}", decisions.size(), Integer.toHexString(report.decisionHash), report.reasons);
        }
        logger.info("ProtocolModifiers: {}", ProtocolModifiers.describeExecution());
        if (simulation != null)
            discardedDeps.report(simulation.nodes().values());
        if (genome.epochChange != null)
            logger.info("Epoch change {}: {}{}{}{}", genome.epochChange, epochChange == null ? "not triggered" : epochChange,
                        genome.epochChange.second == null ? "" : ", then " + (secondEpochChange == null ? "not triggered" : secondEpochChange),
                        topologies.size() > 1 ? " " + topologies.lastEntry().getValue() : "",
                        hasEpochOrders() ? "; steps: " + topologySteps : "");
        if (DIAG.isInfoEnabled() && genome.epochChange != null && topologies.size() > 1)
        {
            StringBuilder sb = new StringBuilder("EPOCHDIAG ").append(genome.lineage).append(' ').append(genome.epochChange.kind).append(" trigger=op").append(genome.epochChange.op).append(' ').append(genome.epochChange.trigger);
            Topology first = topologies.firstEntry().getValue(), last = topologies.lastEntry().getValue();
            for (Plan p : plans)
            {
                if (p.txnId == null) continue;
                accord.topology.Shard s1 = first.forKey(EpochChanges.keys(genome.keyCount).get(0)), s2 = last.forKey(EpochChanges.keys(genome.keyCount).get(0));
                Id c = p.coordinatorNode;
                sb.append(" | op").append(p.op).append(" e").append(p.txnId.epoch()).append(p.txnId.hasPrivilegedCoordinator() ? " priv" : " unpriv")
                  .append(" stop=").append(p.stop)
                  .append(" coordElector=").append(c != null && s1.isInFastPath(c) ? 1 : 0).append("->").append(c != null && s2.isInFastPath(c) ? 1 : 0)
                  .append(" coordRejects=").append(runFeatures.firstAt.containsKey("T" + p.op + ":RECOVER_REPLY_COORD_REJECTS") ? 1 : 0)
                  .append(" recovered=").append(runFeatures.firstAt.containsKey("T" + p.op + ":RECOVERY_STARTED") ? 1 : 0);
                if (p.txnId.epoch() > 2 && maxConflicts != null)
                {
                    // whether some max conflict query of the key began after this newest-epoch transaction was first
                    // sent, and decided from replicas disjoint from those it reached (the shape
                    // max-conflict-ignores-newer-epoch harms); per query, from the oracle's own records
                    Long sentAt = events.get("T" + p.op + ":coord-PRE_ACCEPT");
                    boolean after = false, disjoint = false;
                    for (MaxConflictOracle.Query q : maxConflicts.queries)
                    {
                        // only queries of an older epoch than the transaction's, begun after it was first sent
                        if (sentAt == null || q.epoch >= p.txnId.epoch() || q.startedAt <= sentAt || q.answered.isEmpty())
                            continue;
                        after = true;
                        Set<Id> replicas = new TreeSet<>(quorums.replicasOf(p, true));
                        replicas.retainAll(q.answered);
                        disjoint |= replicas.isEmpty();
                    }
                    sb.append(" olderQueryAfter=").append(after ? 1 : 0).append(" bootstrapDisjoint=").append(disjoint ? 1 : 0);
                }
            }
            if (maxConflicts != null)
                sb.append(" | maxConflictChecks=").append(maxConflicts.checked).append(" queriesWithKey=").append(maxConflicts.log.size());
            sb.append(" | branches");
            for (Branch b : new Branch[] { Branch.RECOVER_COORD_REJECT_NOT_ELECTOR, Branch.PERSIST_INSUFFICIENT_EPOCHS, Branch.MAX_CONFLICT_NEWER_EPOCH, Branch.INVALIDATE_SHARD_NOT_PROMISED })
            {
                if (runFeatures.firstAt.keySet().stream().anyMatch(k -> k.endsWith(':' + b.name())))
                    sb.append(' ').append(b);
            }
            sb.append(" | ").append(genome.epochChange).append(" | ").append(topologySteps);
            DIAG.info(sb.toString());
        }
        logger.info("Outcomes (forced decisions: {}, throttled polls: {}):\n{}", forcedDecisions, throttled, plans.stream().map(p -> p + (p.txnId == null ? "" : "\n\t" + model.get(p.txnId))).collect(Collectors.joining("\n")));
        if (simulation == null)
            return;

        for (Plan plan : plans)
        {
            if (plan.status != Status.COMPLETE && plan.txnId != null)
                logger.info("Incomplete {}:{}", plan, LocalCommands.describe(simulation.nodes().values(), plan.txnId));
            else if (DESCRIBE_ALL && plan.txnId != null)
                logger.info("Complete {}:{}", plan, LocalCommands.describe(simulation.nodes().values(), plan.txnId));
        }
        if (DESCRIBE_ALL)
        {
            Map<String, Integer> byCallback = new TreeMap<>();
            for (DirectedNetwork.AwaitingReply awaiting : simulation.network().awaitingReplies())
            {
                String name = awaiting.callback().getClass().getSimpleName();
                byCallback.merge(name, 1, Integer::sum);
                if (!name.contains("Await"))
                    logger.info("Awaiting reply: {}", awaiting);
            }
            logger.info("Awaiting replies by callback: {}; recoveries: {}", byCallback, recoveries);
            if (maxConflicts != null)
                logger.info("Max conflict queries checked {}: {}", maxConflicts.checked, maxConflicts.log);
            Map<String, Integer> timeoutsByClass = new TreeMap<>();
            for (DirectedTimeouts.LocalTimeout timeout : simulation.timeouts)
            {
                Class<?> c = timeout.timeout().getClass();
                timeoutsByClass.merge(c.getEnclosingClass() == null ? c.getName() : c.getEnclosingClass().getSimpleName() + '.' + c.getSimpleName(), 1, Integer::sum);
            }
            logger.info("Local timeouts by class: {}; pending work complete: {}", timeoutsByClass, simulation.isWorkComplete());
        }
        RunReport.maybeDumpDecisions(decisions);
    }

    /*
     * Network and protocol events
     */

    @Override
    public void onSend(InFlight message)
    {
        if (!message.isReply() && !message.isFromClient())
        {
            PhaseState state = model.stateOf(message);
            Plan plan = state == null ? null : byTxnId.get(state.txnId);
            if (plan != null && state.phase != Phase.OTHER)
                events.putIfAbsent("T" + plan.op + ':' + (state.ballot.equals(Ballot.ZERO) ? "coord-" : "recover-") + state.phase, simulation.calls());
        }
    }

    @Override
    public void onDeliver(InFlight message)
    {
        if (message.isFromClient())
        {
            Plan plan = plans.get((int) message.packet.requestId);
            if (plan.status == Status.PENDING)
                transition(plan, Status.SUBMITTED);
            return;
        }

        Plan plan = planFor(message);
        if (plan == null && hasEpochOrders())
            topologySteps.onDeliver(message, events, simulation.calls());
        if (plan == null || !isOriginal(plan, message))
            return;

        if (message.isReply())
        {
            PhaseState state = model.stateOf(message);
            if (state != null && controlPhaseOf(state.phase) == plan.controlling)
                maybeSettle(plan);
            return;
        }

        Phase phase = controlPhase(message);
        if ((plan.status == Status.LEAKING || (plan.hasStopped() && plan.leaked < plan.leak))
            && isCoordinationPhase(model.stateOf(message).phase) && phase != plan.controlling)
        {
            // the coordinator has leaked a message of its next phase; when leak > 1, the first is delivered before
            // recovery starts (and isolated from recovery), and the second is held until recovery has decided
            if (plan.leaked == 0 && !plan.holdsFinalPreAcceptReply())
                plan.isolated.add(message.dst());
            if (plan.holdsFinalPreAcceptReply())
                plan.leaked = plan.leak;
            else if (++plan.leaked == 1 && plan.status == Status.LEAKING)
                transition(plan, Status.STOPPED);
        }

        if (plan.phase == null)
        {
            if (plan.status == Status.SUBMITTED && phase == Phase.COMMIT)
                transition(plan, Status.SETTLED);
        }
        else if (phase == plan.controlling)
        {
            if (plan.stop && plan.shape != Shape.MINIMAL && phase == Phase.COMMIT && 1 + plan.isolated.size() < maxFailures)
                plan.isolated.add(message.dst());
            maybeSettle(plan);
        }
    }

    @Override
    public void onClientReply(Packet reply)
    {
        Plan plan = plans.get((int) reply.replyId);
        ListResult result = (ListResult) reply.message;
        switch (result.status())
        {
            case HeartBeat:
            case Other:
                return;
            default:
                plan.result = result.status();
                if (!plan.stop || plan.status == Status.RECOVERING
                    || result.status() == ListResult.Status.Invalidated || result.status() == ListResult.Status.Lost
                    || (plan.txnId != null && recoveries.hasCommittedOrInvalidated(plan.txnId)))
                {
                    transition(plan, Status.COMPLETE);
                }
                else if (plan.status == Status.SUBMITTED)
                {
                    // the coordinator completed locally (via LocalExecute) before its outgoing Commit/Apply messages
                    // were controlled; stop and isolate it now so those outgoing messages are dropped and recovery runs
                    if (quorums.delivered(plan, plan.controlling).size() <= 1)
                        plan.controlling = Phase.PRE_ACCEPT;
                    transition(plan, stopping(plan));
                }
                else
                {
                    if (plan.status == Status.STOPPED)
                        maybeIsolate(plan);
                    progress();
                }
        }
    }

    private void onBranch(Branch branch, @Nullable TxnId txnId)
    {
        // (only for our plans' transactions: e.g. not the sync points of bootstrapping after an epoch change)
        if (txnId == null || !byTxnId.containsKey(txnId))
            return;
        recoveries.onBranch(branch, txnId);
        if (branch == Branch.RECOVERY_STOPPED)
        {
            Plan plan = byTxnId.get(txnId);
            if (plan != null && plan.hasStopped() && !plan.isRacing() && !recoveries.isActive(txnId) && plan.result != null
                && (!plan.hasAppliedLocally() || recoveries.hasCommittedOrInvalidated(txnId)))
                transition(plan, Status.COMPLETE);
        }
    }

    /**
     * Isolate the coordinator (and any leaked replicas, for {@link CoordinatorRole#EXCLUDED_WITH_LEAKED}) of a stopped
     * plan, bounded so that {@code lagging.size() + isolatedNodes.size() <= maxFailures}
     */
    private void maybeIsolate(Plan plan)
    {
        if (plan.txnId == null || plan.isSuspectMinority())
            return;
        if (plan.coordinatorRole == CoordinatorRole.EXCLUDED_WITH_LEAKED
            || (plan.hasAppliedLocally() && plan.coordinatorRole != CoordinatorRole.RECOVERER))
        {
            if (plan.hasAppliedLocally() || plan.controlling == Phase.PRE_ACCEPT || ProtocolModifiers.Faults.txnInstability)
                isolateNode(plan.txnId.node);
            if (plan.controlling != Phase.COMMIT || plan.shape == Shape.MINIMAL || ProtocolModifiers.Faults.txnInstability)
            {
                for (Id id : plan.isolated)
                    isolateNode(id);
            }
        }
    }

    private void isolateNode(Id node)
    {
        if (isolatedNodes.contains(node))
            return;
        // do not isolate a node while another active plan is using it as its coordinator or recovery coordinator
        for (Plan other : plans)
        {
            if (other.status != Status.COMPLETE && ((!other.hasStopped() && node.equals(other.coordinatorNode)) || other.recoveringFrom.contains(node)))
                return;
        }
        if (isolatedNodes.size() >= maxFailures || healed)
            return;
        isolatedNodes.add(node);
        while (lagging.size() + isolatedNodes.size() > maxFailures && !lagging.isEmpty())
            lagging.remove(lagging.iterator().next());
    }

    /*
     * Decisions
     */

    private void progress()
    {
        progressAt = simulation.step();
        polls.clear();
    }

    /**
     * Move the plan to a new status (see {@link Status}), recording our progress (see {@link #STALL_DECISIONS}),
     * and isolating the coordinator of a stopped plan if its {@link CoordinatorRole} requires
     */
    private void transition(Plan plan, Status status)
    {
        transition(plan, status, true);
    }

    /**
     * @param isProgress false if the transition was forced to unstall the simulation (so is not progress)
     */
    private void transition(Plan plan, Status status, boolean isProgress)
    {
        plan.status = status;
        if (status == Status.STOPPED)
            maybeIsolate(plan);
        if (isProgress)
            progress();
    }

    /**
     * @return the status of a stopping plan once its controlled phase has reached its quota
     */
    private static Status stopping(Plan plan)
    {
        return plan.leak > 0 ? Status.LEAKING : Status.STOPPED;
    }

    @Override
    public boolean shouldYieldOnTimeout(DirectedTimeouts.LocalTimeout timeout)
    {
        return lateFastPath.shouldYield(timeout);
    }

    /**
     * Decide the next event of the simulation, by the first available of:
     * <ol>
     *   <li>fire the LocalExecute timeout that a late fast path yielded on ({@link LateFastPath#shouldYield});</li>
     *   <li>if we have made no progress in {@link #STALL_DECISIONS} decisions, unstall ({@link #unstall});</li>
     *   <li>submit a client request as its plan permits ({@link #canSubmit}), or drop or fail a message as its plan
     *       controls ({@link #control}), collecting those to deliver (except to lagging replicas, {@link #isLagged});</li>
     *   <li>fan out a recovery's await of another transaction ({@link RecoverAwaitFanOut#fanOut});</li>
     *   <li>continue a recovery whose first progress log pass did not begin it ({@link #continueRecovery});</li>
     *   <li>run a Waiting progress log entry to steer a multi-shard plan ({@link MultiShardWaiting#runWaitingProgressLog});</li>
     *   <li>initiate a recovery that is due, then a competing recovery whose race is triggered ({@link #recover});</li>
     *   <li>deliver a random message among those collected, other than a throttled poll ({@link #MAX_POLLS});</li>
     *   <li>advance the clock, if there is timed work;</li>
     *   <li>finish, if all work is complete; and otherwise unstall.</li>
     * </ol>
     */
    @Override
    public @Nullable Decision decide(DirectedSimulation simulation, Choices choices)
    {
        checkRunBudget(choices);
        if (TRACE_STATES)
            traceStates(simulation);
        if (states != null)
            states.record(simulation.calls(), choices);
        maybeChangeEpoch();
        if (hasEpochOrders())
            topologySteps.update(events, simulation.calls());

        for (DirectedTimeouts.LocalTimeout timeout : choices.timeouts)
        {
            if (lateFastPath.shouldYield(timeout))
                return Decision.of(timeout, FIRE, "local execute timeout", lateFastPath.localExecuteTimeoutPlan(timeout));
        }

        if (simulation.step() - progressAt > (topologySteps.isAwaitingStep() ? STEP_STALL_DECISIONS : STALL_DECISIONS))
        {
            // we are making no progress, though there may be messages to deliver; take some action to unstall,
            // and wait another STALL_DECISIONS before doing so again
            progressAt = simulation.step();
            // if unstalling repeatedly has not helped, isolation may be the cause (see heal)
            if (forcedDecisions.getOrDefault("stalled", 0) >= HEAL_AFTER_STALLS)
                heal();
            Decision unstall = unstall(choices);
            if (unstall != null)
            {
                forcedDecisions.merge("stalled", 1, Integer::sum);
                return unstall;
            }
        }

        List<InFlight> deliverable = new ArrayList<>();
        for (InFlight message : choices.messages)
        {
            if (message.isFromClient())
            {
                Plan plan = plans.get((int) message.packet.requestId);
                if (canSubmit(plan))
                {
                    transition(plan, Status.SUBMITTED);
                    return Decision.of(message, DELIVER, "submit", plan);
                }
                if (plan.status != Status.PENDING)
                {
                    // we decided to submit, but our decision was overridden (see DirectedSimulation.Perturber)
                    return Decision.of(message, DELIVER, "submit (delayed)", plan);
                }
                continue;
            }

            Plan plan = planFor(message);
            if (plan == null)
            {
                // (a step of a topology change may be held until some plan's progress, see TopologySteps)
                if (!topologySteps.holds(message))
                    deliverable.add(message);
                continue;
            }

            if (isLagged(plan, message))
                continue;

            switch (control(plan, message))
            {
                case DROP: return Decision.of(message, DROP, isExcluded(plan, message.dst()) ? "coordinator excluded" : "coordinator stopped", plan);
                case FAIL: return Decision.of(message, FAIL, "deny fast quorum", plan);
                case DELIVER: deliverable.add(message);
                case HOLD:
            }
        }

        Decision awaitFanOut = recoverAwaitFanOut.fanOut(choices, deliverable);
        if (awaitFanOut != null)
            return awaitFanOut;

        for (Plan plan : plans)
        {
            if (plan.status == Status.RECOVERING)
            {
                Decision cont = continueRecovery(plan, choices);
                if (cont != null)
                    return cont;
            }
        }

        Decision waiting = multiShardWaiting.runWaitingProgressLog(choices);
        if (waiting != null)
            return waiting;

        for (Plan plan : plans)
        {
            if (plan.status == Status.STOPPED && recoveries.isDue(plan))
            {
                Candidate recover = recover(plan, choices, null);
                if (recover != null)
                    return take(recover);
            }
        }

        for (Plan plan : plans)
        {
            if (plan.isRacing() && recoveries.isRaceTriggered(plan))
            {
                Candidate recover = recover(plan, choices, null);
                if (recover != null)
                    return take(recover);
            }
        }

        int deliverableCount = deliverable.size();
        deliverable.removeIf(this::isThrottledPoll);
        throttled += deliverableCount - deliverable.size();
        if (!deliverable.isEmpty())
        {
            InFlight deliver = random.pick(deliverable);
            if (!deliver.isReply())
                polls.merge(pollKey(deliver), 1, Integer::sum);
            return Decision.of(deliver, DELIVER, "deliver");
        }

        if (choices.canAdvance)
            return Decision.ADVANCE;

        // while a plan awaits a step of a topology change, recurring work may be what the step awaits (e.g. becoming
        // ready needs a sync point, which first awaits a stale TxnId by a wait the test agent schedules as recurring)
        if (!choices.canAdvance && recurringAdvances < MAX_RECURRING_ADVANCES && topologySteps.isAwaitingStep(true)
            && choices.nextAtMillis - choices.nowMillis <= MAX_RECURRING_ADVANCE_MILLIS)
        {
            ++recurringAdvances;
            return Decision.ADVANCE_TO_RECURRING;
        }

        if (simulation.isWorkComplete() && plans.stream().noneMatch(Plan::isStopping)
            && (!recoveries.isAnyActive() || plans.stream().allMatch(p -> p.status == Status.COMPLETE)))
            return null;

        return unstall(choices);
    }

    /**
     * Change topology once, when the plan named by the genome's epoch change reaches its trigger (see {@link EpochChanges})
     */
    /** whether this run orders its epoch change's steps (see {@link TopologySteps}); if not, it records no step events */
    private boolean hasEpochOrders()
    {
        return (options().epochOrderChance > 0 || options().epochQuorumChance > 0 || options().epochLearnChance > 0 || options().secondEpochChance > 0 || options().maxConflictShapeChance > 0) && genome.epochChange != null;
    }

    private void maybeChangeEpoch()
    {
        EpochChanges.Genes change = genome.epochChange;
        if (change == null || simulation.topologies == null || plans.isEmpty())
            return;
        if (!epochChanged)
        {
            if (!isTriggered(change))
                return;
            epochChanged = true;
            EpochChanges.Change next = applyEpochChange(change);
            epochChange = next == null ? "rejected" : "applied";
            if (next == null)
                return;
            topologySteps.onChange(0, next);
            events.putIfAbsent("E:epoch-change", simulation.calls());
            progress();
            return;
        }
        // a second change (see EpochChanges.Genes#second), once the first is applied and its own trigger is reached
        if (change.second != null && !secondEpochChanged && "applied".equals(epochChange) && isTriggered(change.second))
        {
            secondEpochChanged = true;
            EpochChanges.Change next = applyEpochChange(change.second);
            secondEpochChange = next == null ? "rejected" : "applied";
            if (next == null)
                return;
            topologySteps.onChange(1, next);
            events.putIfAbsent("E:epoch-change-2", simulation.calls());
            progress();
        }
    }

    private boolean isTriggered(EpochChanges.Genes change)
    {
        return plans.get(Math.min(change.op, plans.size() - 1)).isAtLeast(change.trigger.status);
    }

    /**
     * @return the change applied, or null if it was not possible
     */
    private @Nullable EpochChanges.Change applyEpochChange(EpochChanges.Genes change)
    {
        Topology current = simulation.topologies.current();
        List<Id> coordinators = new ArrayList<>();
        for (Plan p : plans)
        {
            if (p.coordinatorNode != null)
                coordinators.add(p.coordinatorNode);
        }
        EpochChanges.Change next = EpochChanges.next(current, change, simulation.nodes().keySet(), coordinators, EpochChanges.keys(genome.keyCount));
        boolean applied = false;
        if (next != null)
        {
            // as at cluster startup: we are not running within any simulated task
            Pending.Global.unsafeSetActiveOrigin(DirectedSimulation.Origin.DIRECTOR);
            try { applied = simulation.topologies.update(next.topology); }
            finally { Pending.Global.clearActiveOrigin(); }
        }
        if (!applied)
        {
            logger.debug("Epoch change {} not possible from {}", change, current);
            return null;
        }
        logger.debug("Epoch change {}: {}", change, next.topology);
        topologies.put(next.topology.epoch(), next.topology);
        return next;
    }

    private void checkRunBudget(Choices choices)
    {
        if (startCpuNanos < 0)
            startCpuNanos = CpuTime.nanos();
        else if ((simulation.calls() & 255) == 0 && CpuTime.nanos() - startCpuNanos > (long) (options().maxRunCpuSeconds * 1e9))
            throw new SimulationLimitExceeded("Run exceeded " + options().maxRunCpuSeconds + "s cpu after " + simulation.calls() + " decisions, with " + choices.messages.size() + " messages in flight");
    }

    private static List<Object> pollKey(InFlight message)
    {
        return Arrays.asList(message.src(), message.dst(), message.message().type(), message.txnId());
    }

    /**
     * Only requests concerning a transaction are polls (e.g. CheckStatus, Await): others, such as a bootstrap's
     * GetMaxConflict for each of its ranges, would share one key per pair of nodes and be throttled as if repeated
     */
    private boolean isThrottledPoll(InFlight message)
    {
        return !message.isReply() && message.txnId() != null && polls.getOrDefault(pollKey(message), 0) >= MAX_POLLS;
    }

    private boolean isGateOpen(Gate gate)
    {
        Plan other = plans.get(gate.other);
        switch (gate.event)
        {
            default: throw new AssertionError();
            case SETTLED: return other.isAtLeast(Status.SETTLED);
            case COMPLETE: return other.status == Status.COMPLETE;
            case RECOVERY_DECIDED:
            {
                if (other.status == Status.COMPLETE) return true;
                ProtocolModel.TxnState state = stateOf(other);
                return (state != null && state.hasRecoveryDecided())
                       || recoveries.isAwaiting(other.txnId);
            }
            case RECOVERY_BEGUN:
            {
                if (other.status == Status.COMPLETE) return true;
                ProtocolModel.TxnState state = stateOf(other);
                return state != null && state.hasRecoveryBegun();
            }
            case RECOVERY_REDECIDED:
            {
                if (other.status == Status.COMPLETE) return true;
                ProtocolModel.TxnState state = stateOf(other);
                return state != null && state.recoveryBallotsDecided() >= 2;
            }
        }
    }

    /**
     * @return true if the initiation of the plan's first (or competing) recovery is held by a gate (see {@link Plan.Gate})
     */
    private boolean isRecoveryGated(Plan plan, boolean competing)
    {
        for (Gate gate : plan.gates)
        {
            if (gate.isRecoveryStart() && gate.competing == competing && !isGateOpen(gate))
                return true;
        }
        return false;
    }

    /**
     * Decide what to do with a message concerning a plan's transaction, by the first applicable of:
     * <ol>
     *   <li>deliver client polls (which are outside the protocol), and fail or drop requests to excluded replicas;</li>
     *   <li>deliver anything for a plan that is not yet submitted, or uncontrolled;</li>
     *   <li>hold a phase gated on another plan's progress ({@link #isGated});</li>
     *   <li>hold an earlier transaction's recovery Accept replies, so a later recovery may await it
     *       ({@link RecoverAwaitFanOut#holdsAcceptReply});</li>
     *   <li>stop the first of competing recoveries at its race trigger ({@link RecoveryShaping#controlFirstRecovery});</li>
     *   <li>steer a multi-shard plan's invalidation and precommit ({@link MultiShardWaiting#control});</li>
     *   <li>order BeginRecovery ({@link RecoveryShaping#shapeRecovery});</li>
     *   <li>hold recovery's Accept or NotAccept while a late fast path is pending ({@link LateFastPath#hasPending});</li>
     *   <li>order a (non-first) recovery's Accept ({@link RecoveryShaping#shapeRecoveryAccept});</li>
     *   <li>control the original coordinator's coordination phases ({@link #controlOriginal}); and deliver anything else.</li>
     * </ol>
     * The order matters: e.g. gates apply to recovery as well as to the original coordinator, and the steering of a
     * particular kind of plan (5, 6, 8) overrides the general shaping of recovery (7, 9).
     */
    private Control control(Plan plan, InFlight message)
    {
        if (isClientPollTraffic(message))
            return Control.DELIVER;

        if (!message.isReply() && !message.src().equals(message.dst()))
        {
            if (isExcluded(plan, message.dst()))
                return failOrDrop(message);
        }

        if (plan.status == Status.PENDING || plan.phase == null)
            return Control.DELIVER;

        PhaseState messageState = model.stateOf(message);
        Phase phase = messageState == null ? null : controlPhaseOf(messageState.phase);
        boolean isRecovery = messageState != null && !messageState.ballot.equals(Ballot.ZERO);
        boolean isRecoveryRequest = isRecovery && !message.isReply();
        if (isGated(plan, message, phase, isRecovery))
            return Control.HOLD;

        if (isRecovery && message.isReply() && recoverAwaitFanOut.holdsAcceptReply(plan, messageState))
            return Control.HOLD;

        Ballot firstRecoveryBallot = isRecovery && plan.recoverers > 1 ? recoveries.firstBallot(plan) : null;
        boolean isFirstRecovery = firstRecoveryBallot != null && messageState.ballot.equals(firstRecoveryBallot);
        if (isFirstRecovery)
        {
            Control c = recoveryShaping.controlFirstRecovery(plan, message, messageState);
            if (c != null)
                return c;
        }

        if (plan.isMultiShardPreAcceptStop())
        {
            Control c = multiShardWaiting.control(plan, message, messageState);
            if (c != null)
                return c;
        }

        if (isRecoveryRequest && messageState.phase == Phase.BEGIN_RECOVERY)
            return recoveryShaping.shapeRecovery(plan, messageState, message.dst());

        if (isRecoveryRequest && plan.holdsFinalPreAcceptReply()
            && (messageState.phase == Phase.NOT_ACCEPT || messageState.phase == Phase.ACCEPT)
            && lateFastPath.hasPending(plan))
            return Control.HOLD;

        if (isRecoveryRequest && !isFirstRecovery && messageState.phase == Phase.ACCEPT)
            return recoveryShaping.shapeRecoveryAccept(plan, messageState, message.dst());

        if (!isOriginal(plan, message) || !isCoordinationPhase(messageState.phase))
            return Control.DELIVER;

        return controlOriginal(plan, message, phase);
    }

    /**
     * @return true if the message is of a phase gated on another plan's progress (see {@link Plan.Gate}), for the
     *         original coordinator or (for phases after the controlled phase) a recovery, and the gate is not yet open
     * @param phase the control phase of the message (see {@link Plan#controlPhaseOf}), if any
     */
    private boolean isGated(Plan plan, InFlight message, @Nullable Phase phase, boolean isRecovery)
    {
        if (plan.gates.isEmpty() || phase == null || message.src().equals(message.dst()))
            return false;

        Phase gatedPhase = message.isReply() ? (phase == Phase.ACCEPT ? Phase.COMMIT : null) : phase;
        boolean appliesToRecovery = isRecovery && plan.hasStopped() && plan.controlling != null && gatedPhase != null && gatedPhase.compareTo(plan.controlling) > 0;
        if (gatedPhase == null || (!isOriginal(plan, message) && !appliesToRecovery))
            return false;

        for (Gate gate : plan.gates)
        {
            if (gatedPhase == gate.phase && !gate.isRecoveryStart() && !isGateOpen(gate))
                return true;
        }
        return false;
    }

    /**
     * Decide what to do with a message of the original coordinator's coordination phases: shape the controlled phase
     * (and the phases preceding it) to the plan's {@link Quorums}, then either deliver the remainder late (if the plan
     * continues) or stop the coordinator ({@link #controlStopping})
     * @param phase the control phase of the message (see {@link Plan#controlPhaseOf}), if any
     */
    private Control controlOriginal(Plan plan, InFlight message, @Nullable Phase phase)
    {
        if (plan.status == Status.LEAKING || plan.hasStopped())
            return controlStopping(plan, message, phase);

        if (phase == null || message.isReply())
            return Control.DELIVER;

        if (plan.status == Status.SUBMITTED && phase.compareTo(plan.controlling) > 0)
        {
            // the coordinator has skipped the phase we intended to control (e.g. it took the fast path, so there is no Accept round)
            plan.controlling = phase;
            plan.quotas = null;
            if (logger.isDebugEnabled())
                logger.debug("{} skipped to {}", plan, phase);
        }

        if (phase == Phase.PRE_ACCEPT && (plan.controlling == Phase.ACCEPT || plan.controlling == Phase.COMMIT))
        {
            // shape PreAccept to a slow quorum so that we enter Accept with a minority of replicas untouched by PreAccept
            if (!quorums.isQuotaMet(plan, Phase.PRE_ACCEPT))
                return quorums.isWanted(plan, Phase.PRE_ACCEPT, message.dst()) ? Control.DELIVER : Control.HOLD;
            if (!quorums.hasAllReplies(plan, Phase.PRE_ACCEPT))
                return Control.HOLD;
            return plan.controlling == Phase.COMMIT ? Control.DELIVER : failOrDrop(message);
        }

        if (plan.controlling == Phase.COMMIT && phase == Phase.ACCEPT)
        {
            // also shape the preceding Accept round to a minimal quorum for plan.target, so that we leave a disjoint
            // minority of replicas untouched by Accept, and either enable or deny the fast quorum medium path
            if (!quorums.isQuotaMet(plan, Phase.ACCEPT))
                return quorums.isWanted(plan, Phase.ACCEPT, message.dst()) ? Control.DELIVER : Control.HOLD;
            if (plan.target != Target.FAST)
                return failOrDrop(message);
            return plan.stop ? Control.DROP : quorums.hasAllReplies(plan, Phase.ACCEPT) ? Control.DELIVER : Control.HOLD;
        }

        if (phase != plan.controlling)
            return Control.DELIVER;

        if (!maybeSettle(plan))
        {
            if (quorums.isQuotaMet(plan, plan.controlling))
                return plan.controlling == Phase.ACCEPT && plan.target != Target.FAST ? failOrDrop(message) : Control.DROP;
            return quorums.isWanted(plan, plan.controlling, message.dst()) ? Control.DELIVER : Control.HOLD;
        }

        if (plan.controlling == Phase.ACCEPT && plan.target != Target.FAST)
        {
            // deny the fast quorum medium path, by failing the Accept requests beyond our (slow) quorum
            return failOrDrop(message);
        }

        if (plan.hasStopped() || plan.status == Status.LEAKING)
            return Control.DROP;

        // we have reached our quota and are continuing; deliver the remainder only once the coordinator has received its quorum's replies
        return quorums.hasAllReplies(plan, plan.controlling) ? Control.DELIVER : Control.HOLD;
    }

    private Control controlStopping(Plan plan, InFlight message, @Nullable Phase phase)
    {
        if (message.isReply())
        {
            if (phase != plan.controlling || plan.shape != Shape.MINIMAL)
                return Control.DROP;
            return lateFastPath.holdsFinalReply(plan) ? Control.HOLD : Control.DELIVER;
        }
        if (phase == plan.controlling)
        {
            if (phase == Phase.ACCEPT && plan.target != Target.FAST && message.permits(FAIL))
                return Control.FAIL;
            return Control.DROP;
        }
        if (plan.status == Status.LEAKING)
            return Control.DELIVER;
        if (plan.leaked < plan.leak && plan.txnId != null && !isExcluded(plan, message.dst()))
        {
            ProtocolModel.TxnState state = stateOf(plan);
            if (state == null || !state.hasRecoveryDecided())
                return Control.HOLD;
            Control leak = lateFastPath.controlLeak(plan, message);
            return leak == null ? Control.DELIVER : leak;
        }
        return Control.DROP;
    }

    /**
     * @return true if the plan's controlled phase has reached its quota (updating its status if necessary)
     */
    private boolean maybeSettle(Plan plan)
    {
        if (plan.status != Status.SUBMITTED)
            return true;

        if (!quorums.isQuotaMet(plan, plan.controlling))
            return false;

        if (plan.stop && plan.shape == Shape.MINIMAL && plan.controlling != Phase.COMMIT && !quorums.hasRepliesToSettle(plan, plan.controlling))
            return false;

        transition(plan, !plan.stop ? Status.SETTLED : plan.holdsFinalPreAcceptReply() ? Status.STOPPED : stopping(plan));
        if (logger.isDebugEnabled())
            logger.debug("{} reached quota {}", plan, plan.quotas);
        return true;
    }

    private boolean canSubmit(Plan plan)
    {
        if (plan.status != Status.PENDING)
            return false;
        if (topologySteps.holds(plan, EpochChanges.Held.SUBMIT))
            return false;
        if (plan.op == 0)
            return true;

        Plan prev = plans.get(plan.op - 1);
        switch (plan.submitAfter)
        {
            default: throw new AssertionError();
            case PREVIOUS_SUBMITTED:
                if (plan.quorumOverlap != Plan.QuorumOverlap.ANY && prev.gates.isEmpty() && prev.controlling != null && prev.txnId != null
                    && prev.stop
                    && !quorums.isQuotaMet(prev, Phase.PRE_ACCEPT))
                    return false;
                return prev.isAtLeast(Status.SUBMITTED);
            case PREVIOUS_SETTLED: return prev.isAtLeast(Status.SETTLED);
            case PREVIOUS_COMPLETE: return prev.status == Status.COMPLETE || (prev.stop && prev.isAtLeast(Status.SETTLED));
        }
    }

    /*
     * Recovery
     */

    /**
     * A decision we may make, together with its effect on our plans if we do make it
     */
    private static class Candidate
    {
        final Decision decision;
        final @Nullable Plan plan;
        final @Nullable Status status;
        /** if non-null, the decision is forced (i.e. not part of a plan), and is counted against this name */
        final @Nullable String forced;
        final @Nullable Runnable onTaken;

        Candidate(Decision decision, @Nullable Plan plan, @Nullable Status status, @Nullable String forced, @Nullable Runnable onTaken)
        {
            this.decision = decision;
            this.plan = plan;
            this.status = status;
            this.forced = forced;
            this.onTaken = onTaken;
        }
    }

    private Decision take(Candidate candidate)
    {
        if (candidate.onTaken != null)
            candidate.onTaken.run();
        if (candidate.status != null)
            transition(candidate.plan, candidate.status, candidate.forced == null);
        if (candidate.forced != null)
        {
            if (candidate.plan != null)
                ++candidate.plan.forcedRelease;
            forcedDecisions.merge(candidate.forced, 1, Integer::sum);
            if (logger.isDebugEnabled())
                logger.debug("Forced: {}", candidate.decision);
        }
        return candidate.decision;
    }

    private boolean mayRun(Choice choice)
    {
        if (isolatedNodes.contains(choice.node()))
            return false;
        // durability requests (e.g. of bootstrapping after a topology change) time out after hours or days, far
        // beyond the horizon of a directed run, and their requesters may treat a timeout as a failure of the test
        if (choice instanceof DirectedTimeouts.LocalTimeout && isDurabilityTimeout((DirectedTimeouts.LocalTimeout) choice))
            return false;
        Plan plan = choice.txnId() == null ? null : byTxnId.get(choice.txnId());
        if (isExcluded(plan, choice.node()))
            return false;
        return !(choice instanceof ProgressLogChoice) || ((ProgressLogChoice) choice).runKind != TxnStateKind.Home || recoveries.mayStart(choice.txnId());
    }

    private static boolean isDurabilityTimeout(DirectedTimeouts.LocalTimeout timeout)
    {
        return timeout.timeout().getClass().getEnclosingClass() == DurabilityService.class;
    }

    /**
     * When the first pass of {@code MaybeRecover} on a recovering node observes a higher progress token (e.g. an
     * {@code Accepted} peer) and re-queues its {@code Home} entry without starting {@code BeginRecovery}, run the
     * second pass so that {@code PrepareRecovery}/{@code BeginRecovery} is invoked
     */
    private @Nullable Decision continueRecovery(Plan plan, Choices choices)
    {
        if (plan.txnId == null || plan.recoveringFrom.isEmpty())
            return null;
        Id node = plan.recoveringFrom.get(plan.recoveringFrom.size() - 1);
        if (plan.continuedRecovery.contains(node) || isolatedNodes.contains(node))
            return null;
        ProtocolModel.TxnState state = stateOf(plan);
        if (hasSentRecoveryFrom(state, node) || hasInFlightMessagesFor(plan, node))
            return null;
        for (ProgressLogChoice choice : choices.progressLog)
        {
            if (choice.runKind == TxnStateKind.Home && choice.progress == Progress.Queued
                && plan.txnId.equals(choice.txnId) && node.equals(choice.node()))
            {
                plan.continuedRecovery.add(node);
                return Decision.of(choice, RUN, "continue recover", plan);
            }
        }
        return null;
    }

    private static boolean hasSentRecoveryFrom(@Nullable ProtocolModel.TxnState state, Id node)
    {
        if (state == null)
            return false;
        for (Ballot ballot : state.ballots())
        {
            if (!ballot.equals(Ballot.ZERO) && ballot.node.equals(node))
                return true;
        }
        return false;
    }

    /**
     * Initiate recovery of a stopped transaction from a home shard replica other than the coordinator if possible.
     * If no other replica is able to (e.g. if it was not contacted by a minimal quorum), we fall back to the
     * coordinator itself (which we may consider equivalent to the coordinator restarting)
     *
     * @param forced if non-null, the reason we are forced to recover (i.e. not as planned)
     */
    private @Nullable Candidate recover(Plan plan, Choices choices, @Nullable String forced)
    {
        if (forced == null && multiShardWaiting.defersRecovery(plan))
            return null;
        boolean isCompeting = !plan.recoveringFrom.isEmpty();
        if (isCompeting ? (forced == null && !recoveries.mayStartCompeting(plan)) : !recoveries.mayStart(plan.txnId))
            return null;
        if (forced == null && !plan.gates.isEmpty() && isRecoveryGated(plan, isCompeting))
            return null;
        if (forced == null && !isCompeting && topologySteps.holds(plan, EpochChanges.Held.RECOVERY))
            return null;
        List<ProgressLogChoice> candidates = new ArrayList<>();
        ProgressLogChoice coordinator = null;
        for (ProgressLogChoice choice : choices.progressLog)
        {
            if (choice.runKind != TxnStateKind.Home || !plan.txnId.equals(choice.txnId) || plan.recoveringFrom.contains(choice.node()))
                continue;
            if (choice.node().equals(multiShardWaiting.invalidatingFrom(plan)) && forced == null)
                continue;
            if (isExcluded(plan, choice.node()) && forced == null && !choice.node().equals(plan.txnId.node))
                continue;
            if (isolatedNodes.contains(choice.node()) && forced == null)
                continue;

            if (choice.node().equals(plan.txnId.node)) coordinator = choice;
            else candidates.add(choice);
        }

        // the coordinator should be the first recoverer if it is to recover at all, else it may be excluded
        boolean permitCoordinator = !plan.excludesCoordinatorFromRecovery();
        boolean preferCoordinator = plan.coordinatorRole == CoordinatorRole.RECOVERER && permitCoordinator && plan.recoveringFrom.isEmpty();
        ProgressLogChoice pick;
        String category = "recover";
        if (preferCoordinator && coordinator != null) { pick = coordinator; category = "recover (by coordinator)"; }
        else if (!candidates.isEmpty()) pick = random.pick(candidates);
        else if (coordinator != null && (permitCoordinator || forced != null))
        {
            pick = coordinator;
            category = "recover (by coordinator)";
            if (!preferCoordinator)
                forced = forced == null ? "recover by coordinator" : forced + " by coordinator";
        }
        else return null;

        Id node = pick.node();
        Decision decision = Decision.of(pick, RUN, category + (plan.recoveringFrom.isEmpty() ? "" : " (competing)"), plan);
        return new Candidate(decision, plan, Status.RECOVERING, forced, () -> plan.recoveringFrom.add(node));
    }

    /*
     * Unstalling
     */

    private @Nullable Decision unstall(Choices choices)
    {
        // first time out the stopped coordinators, so their clients may learn the outcome of recovery
        for (DirectedNetwork.AwaitingReply awaiting : choices.awaitingReplies)
        {
            if (awaiting.isClientPoll())
                continue;
            Plan plan = awaiting.txnId() == null ? null : byTxnId.get(awaiting.txnId());
            if (plan != null && plan.hasStopped() && (plan.status == Status.RECOVERING || recoveries.isDue(plan)) && awaiting.node().equals(plan.txnId.node)
                && (recoveries.hasCommittedOrInvalidated(plan.txnId) || !hasInFlightMessages(plan)))
                return Decision.of(awaiting, TIMEOUT, "timeout stopped coordinator", plan);
        }

        // otherwise pick fairly between initiating recoveries early, releasing held messages, and the benign unstall
        // since any one category may be available indefinitely without resolving the stall
        Candidate pick = Reservoir.sampleNonNull(random, recoverEarly(choices), release(choices), benignUnstall(choices));
        if (pick == null && recoveries.isLimited())
        {
            // we have nothing else to do, so permit a recovery regardless of the limit
            Decision decision = recoveries.ignoringLimit(() -> unstall(choices));
            if (decision != null)
                forcedDecisions.merge("ignored recovery limit", 1, Integer::sum);
            return decision;
        }
        if (pick == null && heal())
            return unstall(choices);
        if (pick == null)
            return releaseThrottled(choices);
        return take(pick);
    }

    /**
     * As a last resort, lift all isolation and exclusion (see {@link ScenarioState#healed}), so that isolated nodes
     * may learn the outcomes of transactions whose messages to them were dropped (e.g. a recovery's Commit), and run
     * their progress logs
     * @return true if anything was isolated or excluded, so that healing may unstall the simulation
     */
    private boolean heal()
    {
        if (healed)
            return false;
        boolean any = !isolatedNodes.isEmpty();
        for (Plan plan : plans)
        {
            if (plan.txnId != null && plan.hasStopped())
            {
                for (Id node : simulation.nodes().keySet())
                    any |= isExcluded(plan, node);
            }
        }
        if (!any)
            return false;
        healed = true;
        isolatedNodes.clear();
        forcedDecisions.merge("heal isolation", 1, Integer::sum);
        return true;
    }

    /**
     * As a last resort, lift the throttle on polls and deliver one (see {@link #MAX_THROTTLE_RELEASES})
     */
    private @Nullable Decision releaseThrottled(Choices choices)
    {
        if (throttleReleases >= MAX_THROTTLE_RELEASES)
            return null;
        InFlight message = Reservoir.sample(random, choices.messages, this::isThrottledPoll);
        if (message == null)
            return null;
        ++throttleReleases;
        polls.clear();
        forcedDecisions.merge("release throttled poll", 1, Integer::sum);
        polls.merge(pollKey(message), 1, Integer::sum);
        return Decision.of(message, DELIVER, "release throttled poll");
    }

    /**
     * if any planned recoveries are not yet due, they may be what we are stalled on; initiate one early
     */
    private @Nullable Candidate recoverEarly(Choices choices)
    {
        for (Plan plan : plans)
        {
            if (!plan.isStopping() && !plan.isRacing())
                continue;

            Candidate recover = recover(plan, choices, "recover early");
            if (recover != null)
                return recover;
        }
        return null;
    }

    /**
     * deliver a message we are holding back (or submit a transaction early)
     */
    private @Nullable Candidate release(Choices choices)
    {
        InFlight message = Reservoir.sample(random, choices.messages, m -> {
            if (isClientPoll(m.awaiting()) || isThrottledPoll(m))
                return false;
            Plan plan = planForOrClient(m);
            if (plan == null)
                return topologySteps.holds(m);
            return !m.isFromClient() || plan.status == Status.PENDING;
        });
        if (message == null)
            return null;

        Plan plan = planForOrClient(message);
        return new Candidate(Decision.of(message, DELIVER, "release", plan), plan, message.isFromClient() ? Status.SUBMITTED : null, "release", null);
    }

    /**
     * permit the progress log to run, or time out a callback; this may include a stopped coordinator recovering
     * its own transaction, which we may consider equivalent to the coordinator's node restarting
     */
    private @Nullable Candidate benignUnstall(Choices choices)
    {
        // after repeated stalls, time out awaited replies fairly between kinds, as a growing number of one kind
        // (e.g. Waiting progress log polls) may otherwise starve the timeout a stalled coordination needs
        Decision decision = benign.unstall(choices, this::mayRun, forcedDecisions.getOrDefault("stalled", 0) >= HEAL_AFTER_STALLS);
        if (decision == null)
            return null;

        String kind = decision.choice.kind() + (decision.choice instanceof ProgressLogChoice ? ":" + ((ProgressLogChoice) decision.choice).runKind : "");
        Plan plan = byTxnId.get(decision.choice.txnId());
        if (plan != null && plan.hasStopped() && decision.choice instanceof ProgressLogChoice && decision.choice.node().equals(plan.txnId.node))
            kind += " (stopped coordinator)";
        return new Candidate(decision, null, null, "unstall " + kind, null);
    }

    /*
     * Message classification
     */

    private static @Nullable Phase controlPhase(InFlight message)
    {
        if (!(message.message() instanceof Request))
            return null;
        return controlPhaseOf(Phase.of(message.message()));
    }
}
