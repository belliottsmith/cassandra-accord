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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.burn.BurnTestTopologyService;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.GetMaxConflict;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.EpochChanges.Held;
import accord.test.impl.directed.EpochChanges.Order;
import accord.test.impl.directed.EpochChanges.LearnShape;
import accord.test.impl.directed.EpochChanges.LearnSize;
import accord.test.impl.directed.EpochChanges.PlanEvent;
import accord.test.impl.directed.EpochChanges.ReadyQuorum;
import accord.test.impl.directed.EpochChanges.ReadyShape;
import accord.test.impl.directed.EpochChanges.Role;
import accord.test.impl.directed.EpochChanges.Step;
import accord.test.impl.directed.Plan.Status;
import accord.topology.ActiveEpoch;
import accord.topology.Shard;
import accord.utils.RandomSource;
import accord.utils.MessageTask;

/**
 * Orders the steps of a topology change (see {@link EpochChanges.Step}) relative to plans' progress, as the
 * change's {@link Order}s specify, by holding whichever comes second: a step's messages (a node's
 * {@code TopologyNotify} or topology fetch reply; a node's {@code SyncComplete} announcements), or a plan's submission
 * or first recovery. Also records when each step happens at the nodes of each role, as events for temporal features.
 *
 * Holds apply only once the change has been applied, and like other holds are released if the run stalls.
 */
class TopologySteps
{
    final ScenarioState scenario;
    /** the run's changes, through which roles of other changes are resolved (see {@link EpochSteps#nodes}) */
    final EpochSteps steps;
    /** the genes of this change */
    final EpochChanges.Genes genes;
    /** the change applied, if any */
    private @Nullable EpochChanges.Change change;
    private long epoch;
    private List<RoutingKey> keys;
    /** for each shaped recipient, the replicas whose announcements reach it before the release (see {@link #readyQuorum}) */
    private final Map<Id, Set<Id>> readyQuorums = new HashMap<>();
    private @Nullable Set<Id> firstLearners;
    private int syncApplyToLeavingBeforeLearn, syncApplyToLeavingAfterLearn;
    /**
     * the nodes that have learned the new epoch; that have announced being ready to coordinate it; and to which it
     * is quorum ready (for the scenario's keys)
     */
    private final Set<Id> learned = new HashSet<>(), ready = new HashSet<>(), synced = new HashSet<>();

    TopologySteps(ScenarioState scenario, EpochSteps steps, EpochChanges.Genes genes)
    {
        this.scenario = scenario;
        this.steps = steps;
        this.genes = genes;
    }

    private List<Order> orders()
    {
        return genes.orders;
    }

    boolean isApplied()
    {
        return change != null;
    }

    /** the prefix of the events of this change's steps (e.g. {@code N.joining:learn}, or {@code N2.} for the second) */
    private String eventPrefix()
    {
        return genes.index == 0 ? "N." : "N" + (genes.index + 1) + '.';
    }

    void onChange(EpochChanges.Change change)
    {
        this.change = change;
        this.epoch = change.topology.epoch();
        this.keys = EpochChanges.keys(scenario.genome.keyCount);
    }

    boolean isActive()
    {
        return change != null && !orders().isEmpty();
    }

    /**
     * Note the steps that have happened (learning is read from each node's topology, as a node may also learn by
     * fetching it), and record them as events for temporal features
     */
    void update(Map<String, Long> events, long now)
    {
        if (change == null)
            return;
        for (Map.Entry<Id, Node> e : scenario.simulation.nodes().entrySet())
        {
            if (!learned.contains(e.getKey()) && e.getValue().topology().epoch() >= epoch)
            {
                learned.add(e.getKey());
                for (String role : rolesOf(e.getKey()))
                    events.putIfAbsent(eventPrefix() + role + ":learn", now);
            }
            if (!synced.contains(e.getKey()) && isQuorumReady(e.getValue()))
            {
                synced.add(e.getKey());
                for (String role : rolesOf(e.getKey()))
                    events.putIfAbsent(eventPrefix() + role + ":synced", now);
            }
        }
    }

    /**
     * Note a node's announcement that it is ready to coordinate the new epoch, once delivered to another node
     */
    void onDeliver(InFlight message, Map<String, Long> events, long now)
    {
        if (change != null && !message.src().equals(message.dst()))
        {
            // sync point Applies reaching the leaving replica, before and after it learned the new epoch (diagnostics)
            if (message.message() instanceof accord.messages.Apply && message.txnId() != null && message.txnId().isSyncPoint()
                && change.leaving.contains(message.dst()))
            {
                if (learned.contains(message.dst())) ++syncApplyToLeavingAfterLearn;
                else ++syncApplyToLeavingBeforeLearn;
            }
        }
        if (change == null || message.src().equals(message.dst()) || !isReadyAnnouncement(message))
            return;
        if (ready.add(message.src()))
        {
            for (String role : rolesOf(message.src()))
                events.putIfAbsent(eventPrefix() + role + ":ready", now);
        }
    }

    /**
     * @return true if the message is a step that some order holds until a plan's progress, or an announcement of
     *         readiness that the change's {@link ReadyShape} holds
     */
    boolean holds(InFlight message)
    {
        if (holdsByShape(message) || holdsByLearnShape(message) || holdsByMaxConflictShape(message))
            return true;
        if (!isActive())
            return false;
        for (Order order : orders())
        {
            if (order.stepFirst)
                continue;
            if (order.untilLatest ? hasLearnedLatest(message.dst()) : isAt(scenario.plans.get(order.op), order.event))
                continue;
            Set<Id> subjects = order.step == Step.MAX_CONFLICT ? Collections.emptySet() : subjects(order);
            switch (order.step)
            {
                default: throw new AssertionError();
                case MAX_CONFLICT:
                    if (message.message() instanceof GetMaxConflict) return true;
                    break;
                case LEARN:
                    if (subjects.contains(message.dst()) && isLearning(message)) return true;
                    break;
                case READY:
                    if (subjects.contains(message.src()) && !message.src().equals(message.dst()) && isReadyAnnouncement(message)) return true;
                    break;
                case SYNCED:
                    if (subjects.contains(message.dst()) && !message.src().equals(message.dst()) && isReadyAnnouncement(message)) return true;
                    break;
            }
        }
        return false;
    }

    /**
     * @return true if an order holds the plan's submission (or first recovery) until a step has happened. Before the
     *         change is applied, such an order also holds the plan until it is, if another plan's progress triggers
     *         the change (for a submission, an earlier plan, which is likely to progress without this one): else
     *         e.g. the plan's TxnId would be of the earlier epoch, and the step irrelevant to it
     */
    boolean holds(Plan plan, Held held)
    {
        if (orders().isEmpty())
            return false;
        for (Order order : orders())
        {
            if (!order.stepFirst || order.op != plan.op || order.held != held)
                continue;
            if (change == null)
            {
                int trigger = genes.op;
                if (!steps.isAttempted(genes.index) && (held == Held.SUBMIT ? trigger < plan.op : trigger != plan.op))
                    return true;
                continue;
            }
            Set<Id> subjects = subjects(order);
            if (!subjects.isEmpty() && !happened(order.step).containsAll(subjects))
                return true;
        }
        return false;
    }

    /**
     * @return true if some plan is held awaiting a step (its submission, or its stopped coordinator's recovery), which
     *         may take many deliveries of the change's own traffic (e.g. the visibility sync points of becoming ready)
     */
    boolean isAwaitingStep()
    {
        return isAwaitingStep(false);
    }

    /**
     * @param applied only steps of the applied change (not the change itself, which awaits plans' progress)
     */
    boolean isAwaitingStep(boolean applied)
    {
        if (orders().isEmpty() || (applied && change == null))
            return false;
        for (Plan plan : scenario.plans)
        {
            if ((plan.status == Status.PENDING && holds(plan, Held.SUBMIT)) || (plan.status == Status.STOPPED && holds(plan, Held.RECOVERY)))
                return true;
        }
        return false;
    }

    /**
     * @return true if every change of the run has been attempted, and the node has learned the latest epoch
     */
    private boolean hasLearnedLatest(Id node)
    {
        return steps.hasLearnedLatest(node);
    }

    private @Nullable ReadyShape readyShape()
    {
        return genes.readyShape;
    }

    /**
     * @return true if the message is an announcement of readiness from a key shard's replica to a shaped recipient,
     *         from outside the quorum chosen for that recipient, before the shape's release
     */
    private boolean holdsByShape(InFlight message)
    {
        ReadyShape shape = readyShape();
        if (shape == null || change == null || message.src().equals(message.dst()) || !isReadyAnnouncement(message))
            return false;
        if (isAt(scenario.plans.get(shape.releaseOp), shape.releaseEvent))
            return false;
        Id recipient = message.dst();
        if (!shape.allRecipients && !nodes(shape.recipients, shape.recipientsOp).contains(recipient))
            return false;
        if (!keyShardReplicas().contains(message.src()))
            return false;
        return !readyQuorum(shape, recipient).contains(message.src());
    }

    /**
     * @return true if the message would teach a node outside the change's {@link LearnShape}'s first nodes the new
     *         epoch, before the shape's release
     */
    private boolean holdsByLearnShape(InFlight message)
    {
        LearnShape shape = genes.learnShape;
        if (shape == null || change == null || message.src().equals(message.dst()) || !isLearning(message))
            return false;
        if (isAt(scenario.plans.get(shape.releaseOp), shape.releaseEvent))
            return false;
        return !firstLearners(shape).contains(message.dst());
    }

    /** the nodes that learn the new epoch first (see {@link LearnShape}), chosen once */
    private Set<Id> firstLearners(LearnShape shape)
    {
        if (firstLearners != null)
            return firstLearners;

        Set<Id> include = shape.include == null ? Collections.emptySet() : nodes(shape.include, shape.includeOp);
        Set<Id> exclude = shape.exclude == null ? Collections.emptySet() : nodes(shape.exclude, shape.excludeOp);
        List<Id> first = new ArrayList<>(), rest = new ArrayList<>(), last = new ArrayList<>();
        for (Id id : new TreeSet<>(scenario.simulation.nodes().keySet()))
        {
            if (exclude.contains(id)) last.add(id);
            else if (include.contains(id)) first.add(id);
            else rest.add(id);
        }
        Collections.shuffle(rest, new java.util.Random(RandomSource.mixSeed(shape.seed)));
        List<Id> ordered = new ArrayList<>(first);
        ordered.addAll(rest);
        Shard shard = keyShards().get(0);
        int size;
        switch (shape.size)
        {
            default: throw new AssertionError();
            case MINORITY: size = shard.maxFailures; break;
            case QUORUM: size = shard.slowQuorumSize; break;
            case ALL: size = ordered.size(); break;
        }
        if (shape.size != LearnSize.ALL)
            ordered.addAll(last);
        firstLearners = new TreeSet<>(ordered.subList(0, Math.min(size, ordered.size())));
        return firstLearners;
    }

    /**
     * @return true if the message is a bootstrap's max conflict query to a key shard replica outside the quorum the
     *         change's {@link EpochChanges.MaxConflictShape} chooses, before the shape's release
     */
    private boolean holdsByMaxConflictShape(InFlight message)
    {
        EpochChanges.MaxConflictShape shape = genes.maxConflictShape;
        if (shape == null || change == null || !(message.message() instanceof GetMaxConflict) || message.src().equals(message.dst()))
            return false;
        if (isAt(scenario.plans.get(shape.releaseOp), shape.releaseEvent))
            return false;
        if (!keyShardReplicas().contains(message.dst()))
            return false;
        // replicas can be avoided only once the plan has reached them: so query only once it has settled
        if (shape.avoidOp >= 0 && !isAt(scenario.plans.get(shape.avoidOp), PlanEvent.SETTLED))
            return true;
        return !maxConflictQuorum(shape).contains(message.dst());
    }

    private boolean isMaxConflictShapeReleased()
    {
        EpochChanges.MaxConflictShape shape = genes.maxConflictShape;
        return shape != null && isAt(scenario.plans.get(shape.releaseOp), shape.releaseEvent);
    }

    private Set<Id> maxConflictQuorum(EpochChanges.MaxConflictShape shape)
    {
        Set<Id> include = shape.include == null ? Collections.emptySet() : nodes(shape.include, shape.includeOp);
        Set<Id> exclude = new TreeSet<>(shape.exclude == null ? Collections.emptySet() : nodes(shape.exclude, shape.excludeOp));
        if (shape.avoidOp >= 0)
        {
            Plan avoid = scenario.plans.get(shape.avoidOp);
            if (avoid.txnId != null)
                exclude.addAll(scenario.quorums.replicasOf(avoid, true));
        }
        Set<Id> quorum = new TreeSet<>();
        List<Shard> shards = keyShards();
        for (int i = 0 ; i < shards.size() ; ++i)
        {
            Shard shard = shards.get(i);
            List<Id> first = new ArrayList<>(), rest = new ArrayList<>(), last = new ArrayList<>();
            for (Id id : shard.nodes)
            {
                if (exclude.contains(id)) last.add(id);
                else if (include.contains(id)) first.add(id);
                else rest.add(id);
            }
            Collections.shuffle(rest, new java.util.Random(RandomSource.mixSeed(shape.seed + i)));
            List<Id> ordered = new ArrayList<>(first);
            ordered.addAll(rest);
            ordered.addAll(last);
            quorum.addAll(ordered.subList(0, Math.min(shard.slowQuorumSize, ordered.size())));
        }
        return quorum;
    }

    private boolean coversKey(GetMaxConflict query)
    {
        for (RoutingKey key : keys)
        {
            if (query.scope.contains(key))
                return true;
        }
        return false;
    }

    private Set<Id> keyShardReplicas()
    {
        Set<Id> replicas = new TreeSet<>();
        for (Shard shard : keyShards())
            replicas.addAll(shard.nodes);
        return replicas;
    }

    private List<Shard> keyShards()
    {
        List<Shard> shards = new ArrayList<>();
        for (RoutingKey key : keys)
        {
            Shard shard = change.topology.forKey(key);
            if (!shards.contains(shard))
                shards.add(shard);
        }
        return shards;
    }

    /**
     * The replicas of each key shard whose announcements reach the recipient before the release: of each shard's
     * new-epoch replicas, the recipient itself first (its own announcement is delivered directly, so counts once it
     * is ready) unless excluded, then the included role's, then the others in an order the shape's seed determines,
     * and the excluded role's last, so that they are used only if too few others; as many as the shard's quorum for
     * readiness (its slow quorum), or one fewer
     */
    private Set<Id> readyQuorum(ReadyShape shape, Id recipient)
    {
        Set<Id> quorum = readyQuorums.get(recipient);
        if (quorum != null)
            return quorum;

        quorum = new TreeSet<>();
        Set<Id> include = shape.include == null ? Collections.emptySet() : nodes(shape.include, shape.includeOp);
        Set<Id> exclude = shape.exclude == null ? Collections.emptySet() : nodes(shape.exclude, shape.excludeOp);
        List<Shard> shards = keyShards();
        for (int i = 0 ; i < shards.size() ; ++i)
        {
            Shard shard = shards.get(i);
            List<Id> first = new ArrayList<>(), rest = new ArrayList<>(), last = new ArrayList<>();
            for (Id id : shard.nodes)
            {
                if (exclude.contains(id)) last.add(id);
                else if (id.equals(recipient) || include.contains(id)) first.add(id);
                else rest.add(id);
            }
            first.sort((a, b) -> a.equals(recipient) ? -1 : b.equals(recipient) ? 1 : a.compareTo(b));
            Collections.shuffle(rest, new java.util.Random(RandomSource.mixSeed(shape.seed ^ (31L * recipient.id + i))));
            List<Id> ordered = new ArrayList<>(first);
            ordered.addAll(rest);
            ordered.addAll(last);
            int size = shard.slowQuorumSize - (shape.quorum == ReadyQuorum.ONE_SHY ? 1 : 0);
            quorum.addAll(ordered.subList(0, Math.min(size, ordered.size())));
        }
        readyQuorums.put(recipient, quorum);
        return quorum;
    }

    /** the nodes of one of this change's roles (but {@link Role#COORDINATOR}), or none if it is not applied */
    Set<Id> roleNodes(Role role)
    {
        return change == null ? Collections.emptySet() : change.nodes(role);
    }

    private Set<Id> nodes(Role role, int op)
    {
        if (role != Role.COORDINATOR)
            return change.nodes(role);
        Plan plan = scenario.plans.get(op);
        return plan.coordinatorNode == null ? Collections.emptySet() : Collections.singleton(plan.coordinatorNode);
    }

    private Set<Id> happened(Step step)
    {
        switch (step)
        {
            default: throw new AssertionError();
            case LEARN: return learned;
            case READY: return ready;
            case SYNCED: return synced;
        }
    }

    private boolean isQuorumReady(Node node)
    {
        ActiveEpoch active = node.topology().active().ifExists(epoch);
        if (active == null)
            return false;
        for (RoutingKey key : keys)
        {
            if (!active.quorumReady().contains(key))
                return false;
        }
        return true;
    }

    private Set<Id> subjects(Order order)
    {
        return steps.nodes(order.role, order.roleChange, order.roleOp);
    }

    private List<String> rolesOf(Id node)
    {
        List<String> roles = new java.util.ArrayList<>();
        for (Plan plan : scenario.plans)
        {
            if (node.equals(plan.coordinatorNode))
                roles.add("T" + plan.op + "coord");
        }
        for (Role role : new Role[] { Role.LEAVING, Role.JOINING, Role.FLIPPED })
        {
            if (change.nodes(role).contains(node))
                roles.add(role.name().toLowerCase());
        }
        return roles;
    }

    /**
     * @return true if the plan has reached the event (as {@code Scenario#isGateOpen} for the events in common)
     */
    boolean isAt(Plan plan, PlanEvent event)
    {
        switch (event)
        {
            default: throw new AssertionError();
            case SUBMITTED: return plan.isAtLeast(Status.SUBMITTED);
            case SETTLED: return plan.isAtLeast(Status.SETTLED);
            case STOPPED: return plan.hasStopped() || plan.status == Status.COMPLETE;
            case COMPLETE: return plan.status == Status.COMPLETE;
            case RECOVERY_BEGUN:
            {
                if (plan.status == Status.COMPLETE) return true;
                ProtocolModel.TxnState state = scenario.stateOf(plan);
                return state != null && state.hasRecoveryBegun();
            }
            case RECOVERY_DECIDED:
            {
                if (plan.status == Status.COMPLETE) return true;
                ProtocolModel.TxnState state = scenario.stateOf(plan);
                return (state != null && state.hasRecoveryDecided()) || (plan.txnId != null && scenario.recoveries.isAwaiting(plan.txnId));
            }
        }
    }

    /** @return true if the message teaches its recipient the new epoch */
    private boolean isLearning(InFlight message)
    {
        return isLearning(message, epoch);
    }

    static boolean isLearning(InFlight message, long epoch)
    {
        String description = MessageTask.description(message.message());
        if (description != null)
            return description.equals("TopologyNotify:" + epoch);
        return BurnTestTopologyService.fetchedEpoch(message.message()) == epoch;
    }

    private boolean isReadyAnnouncement(InFlight message)
    {
        return ("SyncComplete:" + epoch).equals(MessageTask.description(message.message()));
    }

    @Override
    public String toString()
    {
        return change == null ? "no change" : "leaving " + change.leaving + ", joining " + change.joining + ", flipped " + change.flipped
                                              + "; learned " + learned + ", ready " + ready + ", synced " + synced
                                              + (readyQuorums.isEmpty() ? "" : ", ready quorums " + readyQuorums)
                                              + (firstLearners == null ? "" : ", first learners " + firstLearners)
                                              + ", sync applies to leaving " + syncApplyToLeavingBeforeLearn + '/' + syncApplyToLeavingAfterLearn;
    }
}
