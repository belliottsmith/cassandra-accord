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
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.burn.BurnTestBase;
import accord.impl.PrefixedIntHashKey;
import accord.local.Node.Id;
import accord.test.impl.directed.Plan.Status;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;
import accord.utils.SortedArrays.SortedArrayList;

import static accord.utils.RandomSource.mixSeed;

/**
 * A change of topology (a new epoch) during a directed run, applied once a given plan reaches a given status, so
 * that the protocol's handling of transactions that span epochs is exercised (see {@link ScenarioOptions#epochChangeChance}).
 * Only the shards replicating the scenario's keys change, in one of two ways:
 *  - {@link Kind#ELECTORATE}: the fast path electorate changes (replicas unchanged);
 *  - {@link Kind#OWNERSHIP}: one replica is replaced by a node that did not replicate the shard (which must then
 *    bootstrap), so the run has more nodes than the replication factor.
 * Half of the time, the change concerns a node that coordinates some plan (its elector status flips, or it stops
 * replicating the shard), as the protocol's privileged fast paths and recovery's inferences about coordinators
 * depend on the coordinator's membership.
 */
public class EpochChanges
{
    public enum Kind { ELECTORATE, OWNERSHIP }

    /** the status of a plan at (or after) which the epoch changes */
    public enum Trigger
    {
        /** once the plan's client request is submitted (so its TxnId is likely of the earlier epoch) */
        SUBMITTED(Status.SUBMITTED),
        /** once the plan's controlled phase has reached its quota (or it has committed, if uncontrolled) */
        SETTLED(Status.SETTLED),
        /** once the plan's coordinator has stopped (only for stopping plans) */
        STOPPED(Status.STOPPED),
        /** once the plan's recovery has been initiated (only for stopping plans) */
        RECOVERING(Status.RECOVERING);

        final Status status;

        Trigger(Status status)
        {
            this.status = status;
        }

        boolean requiresStop()
        {
            return this == STOPPED || this == RECOVERING;
        }
    }

    /**
     * The genes of an epoch change (see {@link Genome})
     */
    public static class Genes implements Cloneable
    {
        Kind kind;
        /** the plan whose progress triggers the change (modulo the number of plans) */
        int op;
        Trigger trigger;
        /** determines which replicas, or electors, change */
        long seed;
        /** the change's position in the run: 0 for the first, 1 for its {@link #second} */
        int index;
        /** orderings of the change's steps relative to plans' progress (see {@link Order}; only with {@link ScenarioOptions#epochOrderChance}) */
        List<Order> orders = new ArrayList<>();
        /** the quorums through which the new epoch becomes ready at nodes (see {@link ReadyShape}; only with {@link ScenarioOptions#epochQuorumChance}) */
        @Nullable ReadyShape readyShape;
        /** which nodes learn the new epoch first (see {@link LearnShape}; only with {@link ScenarioOptions#epochLearnChance}) */
        @Nullable LearnShape learnShape;
        /**
         * a second change, applied after this one once its own trigger is reached (see {@link ScenarioOptions#secondEpochChance});
         * it has no orders or shapes of its own
         */
        @Nullable Genes second;
        /** the quorum a bootstrap's max conflict query reaches first (see {@link MaxConflictShape}; only with {@link ScenarioOptions#maxConflictShapeChance}) */
        @Nullable MaxConflictShape maxConflictShape;

        Genes copy()
        {
            try
            {
                Genes copy = (Genes) clone();
                copy.orders = new ArrayList<>();
                for (Order order : orders)
                    copy.orders.add(order.copy());
                copy.readyShape = readyShape == null ? null : readyShape.copy();
                copy.learnShape = learnShape == null ? null : learnShape.copy();
                copy.second = second == null ? null : second.copy();
                copy.maxConflictShape = maxConflictShape == null ? null : maxConflictShape.copy();
                return copy;
            }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static Genes random(RandomSource random, int planCount, ScenarioOptions options)
        {
            return random(random, planCount, options, 0);
        }

        /**
         * @param index the change's position in the run (0 for the first; 1 for its {@link #second})
         */
        static Genes random(RandomSource random, int planCount, ScenarioOptions options, int index)
        {
            float orderChance = options.epochOrderChance, quorumChance = options.epochQuorumChance;
            Genes genes = new Genes();
            genes.index = index;
            genes.kind = random.pick(Kind.values());
            genes.op = random.nextInt(Math.max(1, planCount));
            genes.trigger = random.pick(Trigger.values());
            genes.seed = mixSeed(random.nextLong());
            // drawn last, so that without orders every epoch change is as it was before them
            if (orderChance > 0 && random.decide(orderChance))
            {
                int count = 1 + random.nextInt(MAX_ORDERS);
                for (int i = 0 ; i < count ; ++i)
                    genes.orders.add(Order.random(random, planCount, options, index));
            }
            // drawn last, so that without ready shapes every epoch change is as it was before them
            if (quorumChance > 0 && random.decide(quorumChance))
                genes.readyShape = ReadyShape.random(random, planCount);
            // drawn last, so that without learn shapes every epoch change is as it was before them
            if (options.epochLearnChance > 0 && random.decide(options.epochLearnChance))
                genes.learnShape = LearnShape.random(random, planCount);
            // drawn last, so that without second changes every epoch change is as it was before them
            if (index == 0 && options.secondEpochChance > 0 && random.decide(options.secondEpochChance))
                genes.second = random(random, planCount, options, 1);
            // drawn last, so that without max conflict shapes every epoch change is as it was before them
            if (options.maxConflictShapeChance > 0 && random.decide(options.maxConflictShapeChance))
                genes.maxConflictShape = MaxConflictShape.random(random, planCount);
            return genes;
        }

        void mutate(RandomSource random, int planCount, ScenarioOptions options)
        {
            float orderChance = options.epochOrderChance, quorumChance = options.epochQuorumChance;
            // (drawn only with max conflict shapes enabled, so that otherwise mutations are as they were before them)
            if (options.maxConflictShapeChance > 0 && random.decide(0.2f))
            {
                if (maxConflictShape == null) maxConflictShape = MaxConflictShape.random(random, planCount);
                else if (random.decide(0.2f)) maxConflictShape = null;
                else maxConflictShape.mutate(random, planCount);
                return;
            }
            // (drawn only with second changes enabled, so that otherwise mutations are as they were before them)
            if (index == 0 && options.secondEpochChance > 0 && random.decide(0.2f))
            {
                if (second == null) second = random(random, planCount, options, 1);
                else if (random.decide(0.3f)) second = null;
                else second.mutate(random, planCount, options);
                return;
            }
            // (drawn only with learn shapes enabled, so that otherwise mutations are as they were before them)
            if (options.epochLearnChance > 0 && random.decide(0.3f))
            {
                if (learnShape == null) learnShape = LearnShape.random(random, planCount);
                else if (random.decide(0.2f)) learnShape = null;
                else learnShape.mutate(random, planCount);
                return;
            }
            // (drawn only with ready shapes enabled, so that otherwise mutations are as they were before them)
            if (quorumChance > 0 && random.decide(0.3f))
            {
                if (readyShape == null) readyShape = ReadyShape.random(random, planCount);
                else if (random.decide(0.2f)) readyShape = null;
                else readyShape.mutate(random, planCount);
                return;
            }
            // (drawn only with orders enabled, so that otherwise mutations are as they were before them)
            if (orderChance > 0 && random.decide(0.5f))
            {
                int pick = random.nextInt(3);
                if (orders.isEmpty() || (pick == 0 && orders.size() < MAX_ORDERS)) orders.add(Order.random(random, planCount, options, index));
                else if (pick == 1) orders.remove(random.nextInt(orders.size()));
                else orders.get(random.nextInt(orders.size())).mutate(random, planCount);
                return;
            }
            switch (random.nextInt(4))
            {
                default: throw new AssertionError();
                case 0: kind = random.pick(Kind.values()); break;
                case 1: op = random.nextInt(Math.max(1, planCount)); break;
                case 2: trigger = random.pick(Trigger.values()); break;
                case 3: seed = mixSeed(random.nextLong()); break;
            }
        }

        /** restore the invariants between genes, e.g. after a mutation */
        void normalise(List<Genome.PlanGenes> plans)
        {
            normalise(plans, this);
        }

        /** @param first the run's first change (this, or the change this is the second of) */
        void normalise(List<Genome.PlanGenes> plans, Genes first)
        {
            op = Math.min(op, Math.max(0, plans.size() - 1));
            if (trigger.requiresStop() && !plans.isEmpty() && !plans.get(op).stop)
                trigger = Trigger.SETTLED;
            for (Order order : orders)
                order.normalise(this, first, plans);
            if (readyShape != null)
                readyShape.normalise(kind, plans);
            if (learnShape != null)
                learnShape.normalise(kind, plans);
            if (second != null)
                second.normalise(plans, this);
            if (maxConflictShape != null)
                maxConflictShape.normalise(kind, plans);
        }

        @Override
        public String toString()
        {
            return kind + " when op" + op + ' ' + trigger + (orders.isEmpty() ? "" : ", orders " + orders)
                   + (readyShape == null ? "" : ", ready " + readyShape)
                   + (learnShape == null ? "" : ", learn " + learnShape)
                   + (second == null ? "" : ", then " + second)
                   + (maxConflictShape == null ? "" : ", max conflict " + maxConflictShape);
        }
    }

    static final int MAX_ORDERS = 2;

    /**
     * A step of a topology change, as it happens at one node. Each is a message the director otherwise delivers in
     * random order (see {@link accord.burn.TopologyUpdates}):
     * {@link #LEARN}: the node learns the new epoch ({@code TopologyNotify:<epoch>}, or a reply to its fetch of the
     * topology); {@link #READY}: the node announces to the others that it is ready to coordinate the new epoch
     * ({@code SyncComplete:<epoch>}, once it has bootstrapped any ranges it gains, or synced an electorate change), so
     * that coordinators may stop contacting the earlier epoch's quorums once a quorum of each shard is ready;
     * {@link #SYNCED}: the node has heard enough announcements that the new epoch is quorum ready for the scenario's
     * keys, so it no longer contacts the earlier epoch's quorums when it coordinates, and may coordinate on the
     * privileged fast path if it is an elector of the new epoch even if not of the earlier one (see
     * {@code ActiveEpochs.selectFastPath}); held by holding announcements to the node
     */
    public enum Step
    {
        LEARN, READY, SYNCED,
        /**
         * (bootstrap, only held) a joining node's query of max conflicts ({@code GetMaxConflict}, the first step of
         * bootstrapping a range) reaching the node; held for every recipient, as the queried replicas are of the
         * bootstrap's epoch
         */
        MAX_CONFLICT;

        boolean isHoldOnly()
        {
            return this == MAX_CONFLICT;
        }
    }

    /** the node(s) a step concerns, by their role in the run, so that genes stay meaningful as topologies vary */
    public enum Role
    {
        /** the coordinator of a plan */
        COORDINATOR,
        /** ({@link Kind#OWNERSHIP}) the replica that stops replicating the shard */
        LEAVING,
        /** ({@link Kind#OWNERSHIP}) the node that starts replicating the shard, and so bootstraps */
        JOINING,
        /** ({@link Kind#ELECTORATE}) the replicas whose fast path elector status changes */
        FLIPPED;

        static final Role[] ELECTORATE = { COORDINATOR, FLIPPED };
        static final Role[] OWNERSHIP = { COORDINATOR, LEAVING, JOINING };

        static Role[] of(Kind kind)
        {
            return kind == Kind.ELECTORATE ? ELECTORATE : OWNERSHIP;
        }
    }

    /** an event in the progress of a plan (see {@link Scenario}) */
    public enum PlanEvent
    {
        SUBMITTED, SETTLED, STOPPED, RECOVERY_BEGUN, RECOVERY_DECIDED, COMPLETE;

        boolean requiresStop()
        {
            return this == STOPPED || this == RECOVERY_BEGUN || this == RECOVERY_DECIDED;
        }
    }

    /** what of a plan an {@link Order} may hold */
    public enum Held
    {
        /** the submission of the plan's client request (so the epoch of its TxnId) */
        SUBMIT,
        /** the initiation of its first recovery */
        RECOVERY
    }

    /**
     * An ordering of a step of the topology change (at the nodes of a role) relative to a plan's progress, imposed
     * by holding whichever comes second:
     *  - if {@link #stepFirst}, the plan {@link #op}'s {@link #held} waits until the {@link #step} has happened at
     *    every node of the {@link #role} (e.g. a coordinator submits only once it has learned the new epoch);
     *  - otherwise the {@link #step} waits at the role's nodes until plan {@link #op} reaches {@link #event} (e.g. a
     *    newly elected replica announces it is ready only once an earlier transaction's recovery has decided).
     * Orders apply only once the change is applied, and are released like other holds if the run stalls.
     */
    public static class Order implements Cloneable
    {
        boolean stepFirst;
        Step step;
        Role role;
        /** for {@link Role#COORDINATOR}, the plan whose coordinator */
        int roleOp;
        /** for roles other than {@link Role#COORDINATOR}, the change whose (see {@link Genes#index}): the order's own, or an earlier one */
        int roleChange;
        /** the plan whose progress is ordered against the step */
        int op;
        /** if not {@link #stepFirst}, the event of plan {@link #op} the step waits for */
        PlanEvent event;
        /** if {@link #stepFirst}, what of plan {@link #op} waits for the step */
        Held held;
        /**
         * if not {@link #stepFirst}, hold the step at each node instead until every change of the run has been
         * attempted and the node has learned the latest epoch (e.g. so that a replica answers a bootstrap's query
         * of max conflicts knowing a newer epoch than the bootstrap's); drawn only with second changes (whose own
         * orders order its steps, e.g. a plan's submission after a node learns the second change's epoch)
         */
        boolean untilLatest;

        Order copy()
        {
            try { return (Order) clone(); }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static Order random(RandomSource random, int planCount)
        {
            Order order = new Order();
            order.stepFirst = random.nextBoolean();
            order.step = random.pick(Step.values());
            order.role = random.pick(Role.values());
            order.roleOp = random.nextInt(Math.max(1, planCount));
            order.op = random.nextInt(Math.max(1, planCount));
            order.event = random.pick(PlanEvent.values());
            order.held = random.pick(Held.values());
            return order;
        }

        /** @param index the change the order belongs to (see {@link Genes#index}) */
        static Order random(RandomSource random, int planCount, ScenarioOptions options, int index)
        {
            Order order = random(random, planCount);
            // drawn last, so that without second changes every order is as it was before them
            if (options.secondEpochChance > 0)
                order.untilLatest = random.decide(0.3f);
            // an order of a later change may concern the roles of an earlier one (e.g. its joining replica)
            if (index > 0)
                order.roleChange = random.nextInt(index + 1);
            return order;
        }

        void mutate(RandomSource random, int planCount)
        {
            switch (random.nextInt(5))
            {
                default: throw new AssertionError();
                case 0: stepFirst = !stepFirst; break;
                case 1: step = random.pick(Step.values()); break;
                case 2: role = random.pick(Role.values()); roleOp = random.nextInt(Math.max(1, planCount)); break;
                case 3: op = random.nextInt(Math.max(1, planCount)); break;
                case 4: if (stepFirst) held = random.pick(Held.values()); else event = random.pick(PlanEvent.values()); break;
            }
        }

        void normalise(Genes change, Genes first, List<Genome.PlanGenes> plans)
        {
            roleChange = Math.min(roleChange, change.index);
            int max = Math.max(0, plans.size() - 1);
            op = Math.min(op, max);
            roleOp = Math.min(roleOp, max);
            // a plan's submission can await a step only if the change happens before it: if another, earlier, plan
            // triggers it (see TopologySteps#holds); and its recovery, only if its own recovery does not
            if (stepFirst && held == Held.SUBMIT && op <= change.op)
                op = Math.min(change.op + 1, max);
            if (stepFirst && held == Held.SUBMIT && op <= change.op)
                stepFirst = false;
            if (stepFirst && held == Held.RECOVERY && op == change.op && change.trigger == Trigger.RECOVERING)
                stepFirst = false;
            Role[] roles = Role.of(roleChange == change.index ? change.kind : first.kind);
            boolean valid = false;
            for (Role r : roles)
                valid |= r == role;
            if (!valid)
                role = Role.COORDINATOR;
            boolean stops = !plans.isEmpty() && plans.get(op).stop;
            if (step.isHoldOnly())
                stepFirst = false;
            if (stepFirst)
                untilLatest = false;
            if (!stops && held == Held.RECOVERY)
                held = Held.SUBMIT;
            if (!stops && event.requiresStop())
                event = PlanEvent.SETTLED;
        }

        String subject()
        {
            return role == Role.COORDINATOR ? "coordinator(op" + roleOp + ')' : role.toString() + (roleChange > 0 ? "(change " + roleChange + ')' : "");
        }

        @Override
        public String toString()
        {
            if (untilLatest)
                return step + " " + (step == Step.MAX_CONFLICT ? "at any" : subject()) + " after learning the latest epoch";
            return stepFirst ? "op" + op + ' ' + held + " after " + step + ' ' + subject()
                             : step + " " + (step == Step.MAX_CONFLICT ? "at any" : subject()) + " after op" + op + ' ' + event;
        }
    }

    /** how many of a key shard's new-epoch replicas announce being ready to a shaped recipient before the release */
    public enum ReadyQuorum
    {
        /** exactly the shard's quorum for readiness, so the new epoch becomes ready at the recipient through them */
        MINIMAL,
        /** one short of it, so the new epoch becomes ready at the recipient only once the rest are released */
        ONE_SHY
    }

    /**
     * The quorum of a key shard's new-epoch replicas whose announcements that they are ready to coordinate the new
     * epoch ({@code SyncComplete}) reach each shaped recipient first, and so through which the new epoch becomes
     * quorum ready there (see {@link Step#SYNCED}); the other replicas' announcements to it are held until plan
     * {@link #releaseOp} reaches {@link #releaseEvent}. As a plan's phases are shaped by {@link Quorums}: a size
     * ({@link ReadyQuorum}), and replicas of a role to include (preferred) or exclude (used only if too few others).
     * A node's announcement to itself is delivered directly, so cannot be held: a recipient that is itself ready
     * counts itself.
     */
    public static class ReadyShape implements Cloneable
    {
        /** whether every node's readiness is shaped, or only that of the nodes of {@link #recipients} */
        boolean allRecipients;
        Role recipients;
        int recipientsOp;
        ReadyQuorum quorum;
        /** the role whose replicas the quorums prefer, and the role whose replicas they avoid; or null */
        @Nullable Role include, exclude;
        int includeOp, excludeOp;
        int releaseOp;
        PlanEvent releaseEvent;
        /** determines the rest of each quorum */
        long seed;

        ReadyShape copy()
        {
            try { return (ReadyShape) clone(); }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static ReadyShape random(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            ReadyShape shape = new ReadyShape();
            shape.allRecipients = random.nextBoolean();
            shape.recipients = random.pick(Role.values());
            shape.recipientsOp = random.nextInt(ops);
            shape.quorum = random.pick(ReadyQuorum.values());
            shape.include = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.includeOp = random.nextInt(ops);
            shape.exclude = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.excludeOp = random.nextInt(ops);
            shape.releaseOp = random.nextInt(ops);
            shape.releaseEvent = random.pick(PlanEvent.values());
            shape.seed = mixSeed(random.nextLong());
            return shape;
        }

        void mutate(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            switch (random.nextInt(6))
            {
                default: throw new AssertionError();
                case 0: allRecipients = !allRecipients; break;
                case 1: recipients = random.pick(Role.values()); recipientsOp = random.nextInt(ops); break;
                case 2: quorum = random.pick(ReadyQuorum.values()); break;
                case 3: include = random.decide(0.3f) ? null : random.pick(Role.values()); includeOp = random.nextInt(ops); break;
                case 4: exclude = random.decide(0.3f) ? null : random.pick(Role.values()); excludeOp = random.nextInt(ops); break;
                case 5: releaseOp = random.nextInt(ops); releaseEvent = random.pick(PlanEvent.values()); break;
            }
        }

        void normalise(Kind kind, List<Genome.PlanGenes> plans)
        {
            int max = Math.max(0, plans.size() - 1);
            recipientsOp = Math.min(recipientsOp, max);
            includeOp = Math.min(includeOp, max);
            excludeOp = Math.min(excludeOp, max);
            releaseOp = Math.min(releaseOp, max);
            recipients = valid(kind, recipients);
            if (include != null) include = valid(kind, include);
            if (exclude != null) exclude = valid(kind, exclude);
            if (include == exclude && (include != Role.COORDINATOR || includeOp == excludeOp))
                exclude = null;
            boolean stops = !plans.isEmpty() && plans.get(releaseOp).stop;
            if (!stops && releaseEvent.requiresStop())
                releaseEvent = PlanEvent.SETTLED;
        }

        static Role valid(Kind kind, Role role)
        {
            for (Role r : Role.of(kind))
            {
                if (r == role)
                    return role;
            }
            return Role.COORDINATOR;
        }

        static String subject(Role role, int op)
        {
            return role == Role.COORDINATOR ? "coordinator(op" + op + ')' : role.toString();
        }

        @Override
        public String toString()
        {
            return quorum + " to " + (allRecipients ? "all" : subject(recipients, recipientsOp))
                   + (include == null ? "" : " including " + subject(include, includeOp))
                   + (exclude == null ? "" : " excluding " + subject(exclude, excludeOp))
                   + ", rest after op" + releaseOp + ' ' + releaseEvent;
        }
    }

    /**
     * The quorum of a key shard's replicas that a bootstrap's query of max conflicts ({@code GetMaxConflict}) reaches
     * first, the others only once plan {@link #releaseOp} reaches {@link #releaseEvent}: a slow quorum, preferring the
     * included role's replicas, avoiding the excluded role's and (if {@link #avoidOp} >= 0) the replicas plan
     * {@link #avoidOp}'s transaction reached, so that the bootstrap's view of max conflicts may miss a transaction
     * agreed by a quorum it did not query (e.g. of a newer epoch); in which case the query waits until that plan has
     * settled (only then are its replicas known). Recomputed at each decision.
     */
    public static class MaxConflictShape implements Cloneable
    {
        @Nullable Role include, exclude;
        int includeOp, excludeOp;
        /** the plan whose replicas to avoid, or -1 */
        int avoidOp;
        int releaseOp;
        PlanEvent releaseEvent;
        long seed;

        MaxConflictShape copy()
        {
            try { return (MaxConflictShape) clone(); }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static MaxConflictShape random(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            MaxConflictShape shape = new MaxConflictShape();
            shape.include = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.includeOp = random.nextInt(ops);
            shape.exclude = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.excludeOp = random.nextInt(ops);
            shape.avoidOp = random.decide(0.5f) ? random.nextInt(ops) : -1;
            shape.releaseOp = random.nextInt(ops);
            shape.releaseEvent = random.pick(PlanEvent.values());
            shape.seed = mixSeed(random.nextLong());
            return shape;
        }

        void mutate(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            switch (random.nextInt(4))
            {
                default: throw new AssertionError();
                case 0: include = random.decide(0.3f) ? null : random.pick(Role.values()); includeOp = random.nextInt(ops); break;
                case 1: exclude = random.decide(0.3f) ? null : random.pick(Role.values()); excludeOp = random.nextInt(ops); break;
                case 2: avoidOp = random.decide(0.3f) ? -1 : random.nextInt(ops); break;
                case 3: releaseOp = random.nextInt(ops); releaseEvent = random.pick(PlanEvent.values()); break;
            }
        }

        void normalise(Kind kind, List<Genome.PlanGenes> plans)
        {
            int max = Math.max(0, plans.size() - 1);
            includeOp = Math.min(includeOp, max);
            excludeOp = Math.min(excludeOp, max);
            avoidOp = Math.min(avoidOp, max);
            releaseOp = Math.min(releaseOp, max);
            if (include != null) include = ReadyShape.valid(kind, include);
            if (exclude != null) exclude = ReadyShape.valid(kind, exclude);
            if (include == exclude && (include != Role.COORDINATOR || includeOp == excludeOp))
                exclude = null;
            boolean stops = !plans.isEmpty() && plans.get(releaseOp).stop;
            if (!stops && releaseEvent.requiresStop())
                releaseEvent = PlanEvent.SETTLED;
        }

        @Override
        public String toString()
        {
            return "quorum" + (include == null ? "" : " including " + ReadyShape.subject(include, includeOp))
                   + (exclude == null ? "" : " excluding " + ReadyShape.subject(exclude, excludeOp))
                   + (avoidOp < 0 ? "" : " avoiding op" + avoidOp + "'s replicas")
                   + ", rest after op" + releaseOp + ' ' + releaseEvent;
        }
    }

    /** how many nodes learn the new epoch first (relative to the key shard's new replicas) */
    public enum LearnSize
    {
        /** as many as the key shard tolerates failing ({@code Shard.maxFailures}) */
        MINORITY,
        /** a slow quorum of the key shard */
        QUORUM,
        /** every node but those of the excluded role */
        ALL
    }

    /**
     * Which nodes learn the new epoch first ({@code TopologyNotify}, or a reply to their fetch of it), the others
     * learning it only once plan {@link #releaseOp} reaches {@link #releaseEvent}: so that coordinators and replicas
     * disagree about the current epoch for a controlled interval (e.g. a coordinator of the new epoch contacting
     * replicas that know only the old one, or the reverse). Chosen among all nodes: the included role's first, then
     * the others in seeded order, the excluded role's never (if {@link LearnSize#ALL}) or last. The node that
     * originates the change learns it directly, so always first.
     */
    public static class LearnShape implements Cloneable
    {
        LearnSize size;
        @Nullable Role include, exclude;
        int includeOp, excludeOp;
        int releaseOp;
        PlanEvent releaseEvent;
        long seed;

        LearnShape copy()
        {
            try { return (LearnShape) clone(); }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static LearnShape random(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            LearnShape shape = new LearnShape();
            shape.size = random.pick(LearnSize.values());
            shape.include = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.includeOp = random.nextInt(ops);
            shape.exclude = random.decide(0.5f) ? random.pick(Role.values()) : null;
            shape.excludeOp = random.nextInt(ops);
            shape.releaseOp = random.nextInt(ops);
            shape.releaseEvent = random.pick(PlanEvent.values());
            shape.seed = mixSeed(random.nextLong());
            return shape;
        }

        void mutate(RandomSource random, int planCount)
        {
            int ops = Math.max(1, planCount);
            switch (random.nextInt(4))
            {
                default: throw new AssertionError();
                case 0: size = random.pick(LearnSize.values()); break;
                case 1: include = random.decide(0.3f) ? null : random.pick(Role.values()); includeOp = random.nextInt(ops); break;
                case 2: exclude = random.decide(0.3f) ? null : random.pick(Role.values()); excludeOp = random.nextInt(ops); break;
                case 3: releaseOp = random.nextInt(ops); releaseEvent = random.pick(PlanEvent.values()); break;
            }
        }

        void normalise(Kind kind, List<Genome.PlanGenes> plans)
        {
            int max = Math.max(0, plans.size() - 1);
            includeOp = Math.min(includeOp, max);
            excludeOp = Math.min(excludeOp, max);
            releaseOp = Math.min(releaseOp, max);
            if (include != null) include = ReadyShape.valid(kind, include);
            if (exclude != null) exclude = ReadyShape.valid(kind, exclude);
            if (include == exclude && (include != Role.COORDINATOR || includeOp == excludeOp))
                exclude = null;
            if (size == LearnSize.ALL && exclude == null)
                size = LearnSize.QUORUM;
            boolean stops = !plans.isEmpty() && plans.get(releaseOp).stop;
            if (!stops && releaseEvent.requiresStop())
                releaseEvent = PlanEvent.SETTLED;
        }

        @Override
        public String toString()
        {
            return size + (include == null ? "" : " including " + ReadyShape.subject(include, includeOp))
                   + (exclude == null ? "" : " excluding " + ReadyShape.subject(exclude, excludeOp))
                   + ", rest after op" + releaseOp + ' ' + releaseEvent;
        }
    }

    /**
     * A topology change applied to the cluster, with the nodes of each {@link Role} (but {@link Role#COORDINATOR})
     */
    static class Change
    {
        final Topology topology;
        final Set<Id> leaving = new TreeSet<>(), joining = new TreeSet<>(), flipped = new TreeSet<>();

        Change(Topology topology)
        {
            this.topology = topology;
        }

        Set<Id> nodes(Role role)
        {
            switch (role)
            {
                default: throw new AssertionError();
                case LEAVING: return leaving;
                case JOINING: return joining;
                case FLIPPED: return flipped;
            }
        }
    }

    private EpochChanges() {}

    /**
     * @return the routing keys of the scenario's keys (see {@link Scenario#requests})
     */
    static List<RoutingKey> keys(int keyCount)
    {
        List<RoutingKey> keys = new ArrayList<>();
        for (int k = 0 ; k < keyCount ; ++k)
            keys.add(PrefixedIntHashKey.key(0, k, BurnTestBase.hash(k)).toUnseekable());
        return keys;
    }

    /**
     * @return the next topology (with the nodes whose roles it changes), changing each shard that replicates any of
     *         {@code keys} as {@code genes} specify;
     *         or null if no shard can change (e.g. there is no node to take ownership, or no other valid electorate)
     */
    static @Nullable Change next(Topology current, Genes genes, Collection<Id> nodes, Collection<Id> coordinators, List<RoutingKey> keys)
    {
        List<Shard[]> changes = new ArrayList<>();
        RandomSource random = new DefaultRandom(mixSeed(genes.seed));
        Shard[] shards = current.unsafeGetShards().clone();
        boolean changed = false;
        for (int i = 0 ; i < shards.length ; ++i)
        {
            Shard shard = shards[i];
            if (keys.stream().noneMatch(shard::contains))
                continue;

            List<Id> coordinatingReplicas = new ArrayList<>();
            for (Id id : coordinators)
            {
                if (shard.nodes.contains(id) && !coordinatingReplicas.contains(id))
                    coordinatingReplicas.add(id);
            }
            Id focus = !coordinatingReplicas.isEmpty() && random.nextBoolean() ? random.pick(coordinatingReplicas) : null;
            Shard next = genes.kind == Kind.ELECTORATE ? changeElectorate(shard, random, focus)
                                                       : changeOwnership(shard, random, nodes, focus);
            if (next != null)
            {
                shards[i] = next;
                changed = true;
                changes.add(new Shard[] { shard, next });
            }
        }
        if (!changed)
            return null;

        Change change = new Change(new Topology(current.epoch() + 1, shards));
        for (Shard[] c : changes)
        {
            Shard prev = c[0], next = c[1];
            for (Id id : prev.nodes) if (!next.nodes.contains(id)) change.leaving.add(id);
            for (Id id : next.nodes) if (!prev.nodes.contains(id)) change.joining.add(id);
            for (Id id : next.nodes)
            {
                if (prev.nodes.contains(id) && prev.isInFastPath(id) != next.isInFastPath(id))
                    change.flipped.add(id);
            }
        }
        return change;
    }

    /**
     * @param focus if non-null, a replica whose elector status should flip (if possible)
     */
    private static @Nullable Shard changeElectorate(Shard shard, RandomSource random, @Nullable Id focus)
    {
        // as the clocked burn test's electorate changes (TopologyRandomizer.newFastPath), any size from the recovery
        // quorum up, including those that permit no fast path rejects (unlike DirectedBurn#shrinkElectorates)
        int minSize = shard.recoveryQuorumSize;
        Set<Id> current = electorate(shard);
        if (focus != null)
        {
            Set<Id> flipped = new TreeSet<>(current);
            if (flipped.contains(focus) ? flipped.size() > minSize && flipped.remove(focus) : flipped.add(focus))
                return Shard.create(shard.range, shard.nodes, flipped, shard.flags());
        }
        for (int attempt = 0 ; attempt < 10 ; ++attempt)
        {
            int size = random.nextInt(minSize, shard.nodes.size() + 1);
            List<Id> electorate = new ArrayList<>(shard.nodes);
            while (electorate.size() > size)
                electorate.remove(random.nextInt(electorate.size()));
            if (!current.equals(new TreeSet<>(electorate)))
                return Shard.create(shard.range, shard.nodes, new TreeSet<>(electorate), shard.flags());
        }
        return null;
    }

    /**
     * @param focus if non-null, the replica to replace
     */
    private static @Nullable Shard changeOwnership(Shard shard, RandomSource random, Collection<Id> nodes, @Nullable Id focus)
    {
        List<Id> candidates = new ArrayList<>();
        for (Id id : nodes)
        {
            if (!shard.nodes.contains(id))
                candidates.add(id);
        }
        if (candidates.isEmpty())
            return null;

        Id leaving = focus != null ? focus : shard.nodes.get(random.nextInt(shard.nodes.size()));
        Id joining = random.pick(candidates);
        List<Id> replicas = new ArrayList<>(shard.nodes);
        replicas.remove(leaving);
        replicas.add(joining);
        // the joining node takes the leaving node's place in the electorate, if any
        Set<Id> electorate = electorate(shard);
        if (electorate.remove(leaving))
            electorate.add(joining);
        return Shard.create(shard.range, SortedArrayList.copyUnsorted(replicas, Id[]::new), electorate, shard.flags());
    }

    private static Set<Id> electorate(Shard shard)
    {
        Set<Id> electorate = new TreeSet<>();
        for (Id id : shard.nodes)
        {
            if (shard.isInFastPath(id))
                electorate.add(id);
        }
        return electorate;
    }

    /**
     * @return the smallest fast path electorate for the shard that permits fast path rejects (i.e. is larger than
     *         its fast quorum), or the shard's replication factor if there is none smaller
     */
    static int minElectorateSize(Shard shard, boolean hasPrivileged)
    {
        int minSize = shard.slowQuorumSize;
        while (minSize < shard.nodes.size())
        {
            int fastQuorum = hasPrivileged
                             ? Shard.privilegedWithDepsFastQuorumSize(shard.rf, minSize, shard.recoveryQuorumSize)
                             : Shard.simpleFastQuorumSize(shard.rf, minSize, shard.recoveryQuorumSize);
            if (minSize > fastQuorum)
                break;
            ++minSize;
        }
        return minSize;
    }
}
