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

package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;
import accord.test.impl.directed.schedule.Schedule.Slot;
import accord.topology.Shard;

import static accord.test.impl.directed.Choice.Verb.RUN;

/**
 * The schedule director's starts of recoveries and fetches (R-simplify.md P10): where a planned flow starts (its node
 * or placed by role: {@link #placeNode}), how (a direct Recover, Invalidate or
 * MaybeRecover: direct starts), and what is recorded of the start for diagnosis (the
 * coordinator's progress, the start node's relation to the transaction). The state stays in the director.
 */
final class Starts
{
    private final ScheduleDirector d;

    Starts(ScheduleDirector d)
    {
        this.d = d;
    }

    /**
     * Start a recovery at its start's position (a direct start; starts from the progress log were retired, R-simplify.md P8), at the node its genes choose,
     * by invoking the implementation's recovery entry point ({@code Node.recover}, which {@code MaybeRecover} calls
     * once it finds no progress) with the transaction's full route: whatever the node's progress log holds, and
     * whether or not the transaction appears to be making progress (e.g. its live coordinator answering that it is
     * still coordinating, which makes {@code MaybeRecover} decline)
     * @return the decision, or null if it cannot start yet: an earlier recovery of the transaction has not started,
     *         no node knows the transaction's route, or no reachable node has the start's role
     */
    @Nullable Decision directStart(DirectedSimulation simulation, ScheduleDirector.SFlow flow)
    {
        int op = flow.genes.op;
        for (ScheduleDirector.SFlow rec : d.recoveries.get(op))
        {
            if (rec == flow) break;
            if (rec.startAttempts == 0) return null;
        }
        TxnId txnId = d.context.txnId(op);
        accord.primitives.FullRoute<?> route = txnId == null ? null : d.context.route(op);
        if (route == null)
            return null;
        Id at = startNodeOf(flow);
        if (at == null)
            return null;
        if (flow.genes.entryPoint != null)
            flow.entry = flow.genes.entryPoint;
        else if (!Float.isNaN(flow.genes.entryDraw))
        {
            // (the entry point from the distribution of what the start node knows of X: R-simplify.md O8)
            int row = (flow.knowledge == null ? Schedule.StartKnowledge.WITNESS : flow.knowledge).ordinal();
            flow.entry = Schedule.entryOf(java.util.Arrays.copyOfRange(d.schedule.entryWeights, 4 * row, 4 * row + 4), flow.genes.entryDraw);
        }
        if (flow.genes.entryPoint == null && flow.genes.type == Schedule.FlowType.REC && d.relationStart(flow) != null && flow.entry != Schedule.Entry.RECOVER)
        {
            // (R57: a relation gene's recovery recovers, started where X is known)
            d.counts.merge("relation start entry RECOVER (drawn " + flow.entry + ")", 1, Integer::sum);
            flow.entry = Schedule.Entry.RECOVER;
        }
        boolean maybe = flow.isMaybe();
        Schedule.RecoveryStart via = maybe ? Schedule.RecoveryStart.PREPARE : flow.via();
        // (Recover needs the transaction's definition: the client's, which the harness knows once it is issued)
        accord.primitives.Txn txn = via == Schedule.RecoveryStart.RECOVER ? d.context.txn(op) : null;
        if (via == Schedule.RecoveryStart.RECOVER && txn == null)
        {
            flow.entry = null;
            return null;
        }
        accord.primitives.Participants<?> invalidateWith = via == Schedule.RecoveryStart.INVALIDATE ? invalidateScope(flow, route) : route;
        accord.local.Node node = simulation.nodes().get(at);
        String label = flow.genes.label();
        String mode = maybe ? "MaybeRecover" : via == Schedule.RecoveryStart.RECOVER ? "Recover" : via == Schedule.RecoveryStart.INVALIDATE ? "Invalidate" : "recovery";
        java.util.function.BiConsumer<Object, Throwable> callback = (outcome, fail) -> {
            flow.outcome = fail == null ? (outcome == null ? "done" : "done " + outcome.getClass().getSimpleName()) : "failed " + fail.getClass().getSimpleName();
            d.counts.merge("direct " + mode + " " + flow.outcome + (outcome instanceof accord.primitives.ProgressToken ? " " + ((accord.primitives.ProgressToken) outcome).status : ""), 1, Integer::sum);
            // (measurement, R-gaps.md G6: a recovery failing with a timeout before quiescence, or in the liveness tail)
            if (fail instanceof accord.coordinate.Timeout) d.counts.merge("direct " + mode + " failed Timeout " + (d.inTail() ? "in the tail" : "before quiescence"), 1, Integer::sum);
        };
        d.counts.merge("direct start " + mode, 1, Integer::sum);
        String description = maybe ? "maybe recover " : via == Schedule.RecoveryStart.RECOVER ? "recover directly " : via == Schedule.RecoveryStart.INVALIDATE ? "invalidate " : "recover ";
        DirectedSimulation.StartChoice choice = new DirectedSimulation.StartChoice(node, txnId, description + label, n -> {
            if (via == Schedule.RecoveryStart.RECOVER)
            {
                // straight to the recovery's BeginRecovery round, at a fresh ballot (as Recover.recover draws it). No
                // fast-path decision is assumed (isFastPathDecided false: the replies decide, as for any recovery that
                // does not know the fast path to be durably decided), and no executeAt is known (committedExecuteAt null:
                // Recover learns one from a Redundant reply, and retries with it, as it does when PrepareRecovery calls it)
                accord.coordinate.Recover.recover(n, txnId, txn, route, false, accord.local.CommandStores.LatentStoreSelector.standard(), callback::accept);
            }
            else if (via == Schedule.RecoveryStart.INVALIDATE)
            {
                // straight to BeginInvalidation with the full route (every shard), at a fresh ballot: Invalidate itself
                // proposes the invalidation only if no reply shows the transaction may have been decided (accepted,
                // committed, or pre-accepted without its fast path ruled out), and otherwise recovers it (PrepareRecovery);
                // not transitively invoked by an earlier invalidation (false: which would waive the fast-path check)
                // (given one shard of X's instead: see #invalidateScope)
                accord.coordinate.Invalidate.invalidate(n, txnId, invalidateWith, false, accord.local.CommandStores.LatentStoreSelector.standard(), callback::accept);
            }
            else if (maybe)
            {
                // as the node's progress log would (HomeState.runHome), with the progress its own state shows: so that
                // MaybeRecover's rule (recover only if the transaction has not progressed beyond it) decides
                accord.local.Command command = accord.test.impl.directed.LocalCommands.find(n, txnId, c -> true);
                accord.primitives.ProgressToken token = command == null ? accord.primitives.ProgressToken.NONE : accord.primitives.ProgressToken.NONE.merge(command);
                accord.coordinate.MaybeRecover.maybeRecover(n, txnId, accord.coordinate.Infer.InvalidIf.NotKnownToBeInvalid, route, token, false,
                                                            accord.local.CommandStores.LatentStoreSelector.standard(), callback::accept);
            }
            else
            {
                n.recover(txnId, accord.coordinate.Infer.InvalidIf.NotKnownToBeInvalid, route, accord.local.CommandStores.LatentStoreSelector.standard())
                 .begin(callback::accept);
            }
        });
        d.pendingStarts.put(choice, flow);
        flow.start.done = true;
        flow.startAttempts = 1;
        flow.startNode = at;
        flow.atStart = atStart(flow);
        flow.startRelation = startRelation(flow, at);
        flow.auxKinds.clear();
        return d.count(Decision.of(choice, RUN, "schedule start direct", flow.start));
    }

    /**
     * @return the node a directly started recovery begins at: its genes' node, or one of the reachable nodes of its
     *         placement (or, without a placement gene, a replica that has witnessed the transaction), chosen by a hash of the
     *         flow's genes (so drawing nothing); null if there is none (yet)
     */
    private @Nullable Id startNodeOf(ScheduleDirector.SFlow flow)
    {
        int op = flow.genes.op;
        if (flow.genes.node >= 0)
        {
            for (Id id : d.nodes)
                if (id.id == flow.genes.node && !d.isolated.containsKey(id)) return id;
            return null;
        }
        Id relation = d.relationStart(flow);
        if (relation != null) return relation;
        if (d.schedule.recSameNodeChance > 0 && flow.genes.type == Schedule.FlowType.REC && flow.genes.index >= 2
            && Schedule.unitOf(Schedule.mix(d.schedule.levelsSeed ^ Schedule.mix(("recSameNode:" + flow.genes.label()).hashCode()))) < d.schedule.recSameNodeChance)
        {
            // (recSameNode: at the previous recovery's node, once it has started there and the node is reachable)
            ScheduleDirector.SFlow previous = null;
            for (ScheduleDirector.SFlow f : d.flows)
                if (f.genes.op == op && f.genes.type == Schedule.FlowType.REC && f.genes.index == flow.genes.index - 1) previous = f;
            Id at = previous == null || !previous.start.done ? null : previous.startNode;
            if (at != null && !d.isolated.containsKey(at)) { d.counts.merge("rec same node as previous", 1, Integer::sum); return at; }
            d.counts.merge("rec same node as previous void", 1, Integer::sum);
        }
        if (flow.genes.place != null)
            return placeNode(flow);
        java.util.TreeSet<Id> replicas = new java.util.TreeSet<>();
        for (Shard shard : d.context.shards(op))
            replicas.addAll(shard.nodes);
        Id coordinator = d.context.coordinator(op);
        List<Id> candidates = new ArrayList<>();
        for (Id id : d.nodes)
        {
            if (d.isolated.containsKey(id)) continue;
            // (a recovery without a placement gene: a reachable replica that has witnessed the transaction)
            boolean match = replicas.contains(id) && (id.equals(coordinator) || witnessed(op, id));
            if (match) candidates.add(id);
        }
        if (candidates.isEmpty())
            return null;
        long seed = d.mix(flow.genes.placeIndex ^ 0x5717A27L ^ ((long) flow.genes.index << 32));
        return candidates.get((int) ((d.mix(seed ^ 0x57A27L) >>> 1) % candidates.size()));
    }

    /**
     * under homeRuns=GENES (R-tail.md P2): the node a scheduled Home progress log run of op takes, among the reachable
     * nodes holding a Home entry of op ({@code holders}), by its placement role as {@link #placeNode} matches a
     * recovery's (X_ONLY, BOTH, ... against X = op and a conflicting Y chosen by {@code index}; X's original coordinator
     * only by X_COORD under placeCoord=LOW; key-sharing coordinators avoided under placeAway), chosen by {@code index};
     * if no holder has the role (void), a holder that is not X's coordinator (under LOW) or a key-sharing coordinator
     * (under placeAway) if any, else one other than X's coordinator, else X's coordinator (as a recovery's). {@code outcome[0]} is set to the role's label, "void" appended if so
     */
    @Nullable Id homeNode(int op, Roles.Role role, long index, List<Id> holders, String[] outcome)
    {
        Set<Id> wx = d.context.witnesses(op);
        List<Integer> conflicting = new ArrayList<>();
        for (int other = 0 ; other < d.context.txnCount() ; ++other)
            if (other != op && conflicts(op, other)) conflicting.add(other);
        int y = conflicting.isEmpty() ? -1 : conflicting.get((int) ((d.mix(index ^ 0x7A11L) >>> 1) % conflicting.size()));
        Set<Id> wy = y < 0 ? Set.of() : d.context.witnesses(y);
        Id cy = y < 0 || d.context.coordinator(y).equals(d.context.coordinator(op)) ? null : d.context.coordinator(y);
        Id cx = d.schedule.placeCoord == Schedule.PlaceCoord.LOW ? d.context.coordinator(op) : null;
        Set<Id> away = d.schedule.placeAwayFromCoords ? d.keySharingCoordinators(op) : Set.of();
        List<Id> candidates = new ArrayList<>();
        for (Id id : holders)
        {
            boolean isCy = id.equals(cy) || id.equals(cx) || away.contains(id), inX = wx.contains(id), inY = wy.contains(id);
            boolean match;
            switch (role)
            {
                default: throw new AssertionError(role);
                case Y_COORD: match = id.equals(cy) && !id.equals(cx); break;
                case X_COORD: match = id.equals(d.context.coordinator(op)); break;
                case BOTH: match = !isCy && inX && inY; break;
                case X_ONLY: match = !isCy && inX && !inY; break;
                case Y_ONLY: match = !isCy && inY && !inX; break;
                case NEITHER: match = !isCy && !inX && !inY; break;
            }
            if (match) candidates.add(id);
        }
        outcome[0] = Roles.PLACEMENT.label(role);
        if (candidates.isEmpty())
        {
            outcome[0] += " void";
            // (as a recovery's void fallback: a holder coordinating nothing sharing a key, else one other than X's
            //  coordinator, else X's coordinator)
            for (Id id : holders)
                if (!id.equals(cx) && !away.contains(id)) candidates.add(id);
            if (candidates.isEmpty())
                for (Id id : holders)
                    if (!id.equals(cx)) candidates.add(id);
            if (candidates.isEmpty()) candidates.addAll(holders);
        }
        return candidates.get((int) ((d.mix(index * 0x9E3779B97F4A7C15L ^ 0x40AEL) >>> 1) % candidates.size()));
    }

    /**
     * @return the node a recovery placed by role starts at (see {@link Roles#PLACEMENT}): a reachable node of its
     *         role at this point, chosen by its index (so drawing nothing). If the role is empty here (no conflicting
     *         transaction issued, no node in the intersection, ...),
     *         the gene is void and the fallback is any reachable witness of X (counted). Null if there is none (yet):
     *         the start waits, as for start roles
     */
    private @Nullable Id placeNode(ScheduleDirector.SFlow flow)
    {
        int op = flow.genes.op;
        Roles.Role role = flow.genes.place;
        int index = flow.genes.placeIndex;
        Set<Id> replicas = new java.util.TreeSet<>();
        for (Shard shard : d.context.shards(op))
            replicas.addAll(shard.nodes);
        Set<Id> wx = d.context.witnesses(op);
        List<Integer> conflicting = new ArrayList<>();
        for (int other = 0 ; other < d.context.txnCount() ; ++other)
            if (other != op && conflicts(op, other)) conflicting.add(other);
        int y = conflicting.isEmpty() ? -1 : conflicting.get((int) ((d.mix(index ^ 0x7A11L) >>> 1) % conflicting.size()));
        Set<Id> wy = y < 0 ? Set.of() : d.context.witnesses(y);
        Id cy = y < 0 || d.context.coordinator(y).equals(d.context.coordinator(op)) ? null : d.context.coordinator(y);
        // (PlaceCoord.LOW: X's original coordinator only by its own role, X_COORD)
        Id cx = d.schedule.placeCoord == Schedule.PlaceCoord.LOW ? d.context.coordinator(op) : null;
        Set<Id> away = d.schedule.placeAwayFromCoords ? d.keySharingCoordinators(op) : Set.of();
        List<Id> candidates = new ArrayList<>();
        for (Id id : d.nodes)
        {
            if (d.isolated.containsKey(id)) continue;
            boolean isCy = id.equals(cy) || id.equals(cx) || away.contains(id), inX = wx.contains(id), inY = wy.contains(id);
            boolean match;
            switch (role)
            {
                default: throw new AssertionError(role);
                case Y_COORD: match = id.equals(cy) && !id.equals(cx); break;
                case X_COORD: match = id.equals(d.context.coordinator(op)); break;
                case BOTH: match = !isCy && inX && inY; break;
                case X_ONLY: match = !isCy && inX && !inY; break;
                case Y_ONLY: match = !isCy && inY && !inX; break;
                case NEITHER: match = !isCy && replicas.contains(id) && !inX && !inY; break;
            }
            if (match) candidates.add(id);
        }
        String outcome = Roles.PLACEMENT.label(role);
        if (candidates.isEmpty())
        {
            outcome = Roles.PLACEMENT.label(role) + " void";
            // (placeAway: a witness coordinating nothing sharing a key first)
            for (Id id : d.nodes)
                if (!d.isolated.containsKey(id) && wx.contains(id) && !id.equals(cx) && !away.contains(id)) candidates.add(id);
            if (candidates.isEmpty() && !away.isEmpty())
                for (Id id : d.nodes)
                    if (!d.isolated.containsKey(id) && wx.contains(id) && !id.equals(cx)) candidates.add(id);
            // (PlaceCoord.LOW: if X's coordinator is its only witness, a replica that has not seen X, else the coordinator)
            if (candidates.isEmpty() && cx != null)
                for (Id id : d.nodes)
                    if (!d.isolated.containsKey(id) && replicas.contains(id) && !id.equals(cx)) candidates.add(id);
            if (candidates.isEmpty() && cx != null && !d.isolated.containsKey(cx) && wx.contains(cx)) candidates.add(cx);
        }
        flow.placeOutcome = outcome + (y < 0 ? " noY" : "");
        if (candidates.isEmpty())
            return null;
        Id at = candidates.get((int) ((d.mix(index * 0x9E3779B97F4A7C15L ^ 0x91ACEL) >>> 1) % candidates.size()));
        d.counts.merge("direct placed at X's coordinator " + (!at.equals(d.context.coordinator(op)) ? "no" : role == Roles.Role.X_COORD ? "yes by role" : outcome.endsWith("void") ? "yes void fallback" : "yes"), 1, Integer::sum);
        flow.knowledge = wx.contains(at) ? Schedule.StartKnowledge.WITNESS : role == Roles.Role.NEITHER && !outcome.endsWith("void") ? Schedule.StartKnowledge.NEITHER : Schedule.StartKnowledge.UNSEEN;
        return at;
    }

    /**
     * @return the participants a direct Invalidate is given: the full route, or
     *         (for a transaction of several shards) the route sliced to one shard of X's, chosen by the flow's shard
     *         index with the home shard weighted {@link Schedule#invalidateHomeWeight} against 1 for each other shard
     *         (drawing nothing). Invalidate then promises and proposes on that shard alone.
     */
    private accord.primitives.Participants<?> invalidateScope(ScheduleDirector.SFlow flow, accord.primitives.FullRoute<?> route)
    {
        List<Shard> shards = d.context.shards(flow.genes.op);
        if (flow.genes.shardIndex < 0 || shards.size() <= 1)
        {
            flow.invalidateShard = "single";
            return route;
        }
        float[] weights = new float[shards.size()];
        float total = 0;
        for (int i = 0 ; i < weights.length ; ++i)
            total += weights[i] = shards.get(i).range.contains(route.homeKey()) ? d.schedule.invalidateHomeWeight : 1f;
        double r = ((d.mix(flow.genes.shardIndex ^ 0x5A4D0L) >>> 11) * 0x1.0p-53) * total;
        int chosen = weights.length - 1;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) { chosen = i; break; }
        }
        Shard shard = shards.get(chosen);
        flow.invalidateShard = (shard.range.contains(route.homeKey()) ? "home" : "other") + " of " + shards.size();
        return route.slice(accord.primitives.Ranges.of(shard.range), accord.primitives.Routables.Slice.Minimal);
    }

    /** @return true if both transactions are issued, share a shard, and one's kind witnesses the other */
    private boolean conflicts(int op, int other)
    {
        TxnId x = d.context.txnId(op), y = d.context.txnId(other);
        if (x == null || y == null) return false;
        boolean shared = false;
        for (Shard a : d.context.shards(op))
            for (Shard b : d.context.shards(other))
                shared |= a.range.equals(b.range);
        return shared && (x.kind().witnesses(y) || y.kind().witnesses(x));
    }

    /** @return true if some round of the transaction (by any flow) has been delivered to the node */
    private boolean witnessed(int op, Id node)
    {
        for (Round round : d.parts.rounds)
        {
            // (a round of a flow of no transaction, e.g. a client's, has no label)
            String label = round.txn != null ? round.txn : round.flow.txn;
            if (label != null && d.opOf(label) == op && round.delivered.containsKey(node))
                return true;
        }
        return false;
    }

    /**
     * @return the node's relation to the flow's transaction, from the director's own rounds (for diagnosis: see
     *         {@link #stats}): its coordinator; a node its PreAccept was delivered to; one only a later round of it
     *         (from any flow) was delivered to; a replica nothing of it reached; another node. Suffixed
     *         {@code +othercoord} if the node coordinates another transaction.
     */
    private String startRelation(ScheduleDirector.SFlow flow, @Nullable Id node)
    {
        if (node == null) return "none";
        int op = flow.genes.op;
        String rel;
        if (node.equals(d.context.coordinator(op))) rel = "coordinator";
        else if (d.coordinators[op] != null && saw(d.coordinators[op], Slot.FIRST.ordinal(), node)) rel = "saw-first";
        else
        {
            boolean later = witnessed(op, node);
            boolean replica = false;
            for (Shard shard : d.context.shards(op))
                replica |= shard.nodes.contains(node);
            rel = later ? "saw-later" : replica ? "replica-unseen" : "non-replica";
        }
        for (int other = 0 ; other < d.coordinators.length ; ++other)
            if (other != op && node.equals(d.context.coordinator(other)) && !node.equals(d.context.coordinator(op))) return rel + "+othercoord";
        return rel;
    }

    /** how far the flow's transaction had got when the flow began (for diagnosis: see {@link #stats}) */
    private String atStart(ScheduleDirector.SFlow flow)
    {
        ScheduleDirector.SFlow coord = d.coordinators[flow.genes.op];
        return coord == null ? "none" : (coord.latestKind < 0 ? "nothing" : Slot.values()[coord.latestKind].name()) + (coord.crashed ? " crashed" : "")
                                       + (d.context.isComplete(flow.genes.op) ? " complete" : "");
    }

    /** @return true if the flow may start at the node (see {@link FlowGenes#node}) */
    boolean isAt(ScheduleDirector.SFlow flow, Id node)
    {
        if (flow.genes.node >= 0)
            return flow.genes.node == node.id;
        return true;
    }

    /**
     * A recovery's start is done once it coordinates at a ballot (a first progress log pass may only fetch the
     * transaction's state, and re-queue), or after {@link #MAX_START_ATTEMPTS} attempts; other starts are done once taken
     */
    void updateStart(ScheduleDirector.SFlow flow)
    {
        if (flow.start.done || flow.genes.type != FlowType.REC || flow.startAttempts == 0)
            return;
        for (Flow begun : flow.partsFlows)
        {
            if (begun.ballot() > 0)
            {
                flow.start.done = true;
                return;
            }
        }
        if (flow.startAttempts >= d.MAX_START_ATTEMPTS)
            flow.start.done = true;
    }

    /** @return true if the node has received a request of the flow's round in the slot */
    private boolean saw(ScheduleDirector.SFlow flow, int slot, Id node)
    {
        for (Map.Entry<Round, Integer> e : d.slotOfRound.entrySet())
        {
            if (e.getValue() == slot && d.flowOf(e.getKey().flow) == flow && e.getKey().delivered.containsKey(node))
                return true;
        }
        return false;
    }
}
