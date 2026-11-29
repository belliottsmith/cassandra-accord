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
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedTimeouts;
import accord.test.impl.directed.schedule.Schedule.FaultGenes;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;
import accord.topology.Shard;


/**
 * The schedule director's failures (R-simplify.md P10): crashes of flows (a coordination ended, at a drawn reply
 * level under levels; a crashed node isolated within the failure budget, and healed), node faults' targets
 * ({@link #resolve}; a coordinator round's recipient is resolved by the engine), and the local timeouts the schedule
 * fires ({@link #shouldYieldOnTimeout}). The state (crashes, isolation, lost requests) stays in the director, which
 * enforces it in its prelude.
 */
final class Failures
{
    private final ScheduleDirector d;

    Failures(ScheduleDirector d)
    {
        this.d = d;
    }

    /**
     * Yield on a local timeout the schedule fires (see {@link FlowGenes#localTimeouts}), so that it may fire before the
     * local work it guards completes
     */
    boolean shouldYieldOnTimeout(DirectedTimeouts.LocalTimeout timeout)
    {
        if (d.localTimeoutsToFire.containsKey(timeout))
            return true;
        if (!d.localTimeoutsSeen.add(timeout))
            return false;
        String type = Rounds.timeoutClass(timeout);
        TxnId txnId = timeout.timeout() instanceof accord.messages.Request ? ((accord.messages.Request) timeout.timeout()).primaryTxnId() : null;
        for (ScheduleDirector.SFlow flow : d.flows)
        {
            if (flow.genes.localTimeouts == null || txnId == null || !txnId.equals(d.context.txnId(flow.genes.op)))
                continue;
            Id node = flow.genes.type == FlowType.COORD ? d.context.coordinator(flow.genes.op) : flow.startNode;
            if (!timeout.node().equals(node))
                continue;
            int nth = d.localTimeoutCounts.merge(flow.genes.label() + '/' + type, 1, Integer::sum);
            for (Schedule.LocalTimeoutGenes genes : flow.genes.localTimeouts)
            {
                if (genes.type.equals(type) && genes.nth == nth)
                {
                    d.localTimeoutsToFire.put(timeout, flow);
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * @return true if isolating the node keeps every shard replicating the scenario's keys within its failure budget
     */
    boolean isWithinBudget(Id node)
    {
        for (Shard shard : d.context.keyShards())
        {
            if (!shard.nodes.contains(node))
                continue;
            int count = 1;
            for (Id id : d.isolated.keySet())
                if (shard.nodes.contains(id)) ++count;
            if (count > shard.maxFailures)
                return false;
        }
        return true;
    }

    /**
     * @return the node a fault isolates, or null if it cannot yet be resolved
     */
    @Nullable Id resolve(FaultGenes fault)
    {
        switch (fault.target)
        {
            default: throw new AssertionError();
            case ANY: return d.nodes.get(fault.index % d.nodes.size());
            case NODE:
            {
                for (Id id : d.nodes)
                    if (id.id == fault.index) return id;
                // (a node fault by id carried into another topology by a crossover or seed: never resolved)
                d.counts.merge("fault node unknown", 1, Integer::sum);
                return null;
            }
            case X_COORD: return d.context.coordinator(fault.index);
            case RECOVERER:
            {
                List<ScheduleDirector.SFlow> recs = d.recoveries.get(fault.index);
                return fault.recovery <= recs.size() ? recs.get(fault.recovery - 1).startNode : null;
            }
            // (of a coordinator round's cut, or not: see RoundEngine#resolveLevels)
            case RECIPIENT: throw new AssertionError("resolved by the engine");
        }
    }

    /**
     * End a crashed original coordinator's coordination at its node (see {@link Schedule#crashEndsCoordination}): its
     * node no longer registers the transaction's coordinations at ballot 0, so that it no longer answers CheckStatus
     * that it is coordinating (which makes {@code MaybeRecover} decline to recover, as for a live coordinator)
     */
    void endCoordination(ScheduleDirector.SFlow flow)
    {
        TxnId txnId = d.context.txnId(flow.genes.op);
        accord.local.Node node = txnId == null || d.simulation == null ? null : d.simulation.nodes().get(d.context.coordinator(flow.genes.op));
        if (node == null)
            return;
        List<accord.coordinate.Coordination> ended = new ArrayList<>();
        node.coordinations().forEach(txnId, c -> { if (accord.primitives.Ballot.ZERO.equals(c.ballot())) ended.add(c); });
        for (accord.coordinate.Coordination c : ended)
            node.unregister(c);
        if (!ended.isEmpty())
            d.counts.merge("coordinations ended", ended.size(), Integer::sum);
    }

    /** @return how much of the round its sender had heard by {@code now} (a reply delivered at the call the crash binds to was processed: its consequences are what the crash drops), the least over its shards: none, some, quorum (not all), all (its own reply, local, counted) */
    private String heardAt(Round round, int op, long now)
    {
        List<accord.topology.Shard> shards = d.context.shards(op);
        accord.primitives.TxnId txnId = d.context.txnId(op);
        if (shards == null || shards.isEmpty() || txnId == null) return "?";
        Levels.RoundKind kind = Levels.RoundKind.of(round.kind);
        int worst = 3;
        for (accord.topology.Shard shard : shards)
        {
            int sent = 0, heard = 0;
            for (Id id : round.sent.keySet()) if (shard.contains(id)) ++sent;
            if (sent == 0) continue;
            if (round.flow.node != null && shard.contains(round.flow.node) && !round.replyDelivered.containsKey(round.flow.node)) ++heard;
            for (Map.Entry<Id, Long> e : round.replyDelivered.entrySet()) if (e.getValue() <= now && shard.contains(e.getKey())) ++heard;
            int quorum = Levels.reply(Levels.Level.QUORUM, kind, Levels.Params.of(shard, txnId.fastPath()));
            int state = heard >= sent ? 3 : heard >= quorum ? 2 : heard > (round.flow.node != null && shard.contains(round.flow.node) ? 1 : 0) ? 1 : 0;
            worst = Math.min(worst, state);
        }
        return new String[] { "none", "some", "quorum", "all" }[worst];
    }

    void crash(ScheduleDirector.SFlow flow, long now)
    {
        ++d.crashes;
        flow.crashed = true;
        flow.crashedAt = now;
        if (d.schedule.crashEndsCoordination && flow.genes.type == FlowType.COORD)
            endCoordination(flow);
        d.counts.merge("crash " + flow.genes.type, 1, Integer::sum);
        if (flow.genes.type == FlowType.COORD)
        {
            // (measurement: where a coordinator's crash lands against its original PreAccept)
            Round pa = null;
            for (Round r : d.parts.rounds)
                if (r.flow.kind == Flow.Kind.COORD && "PRE_ACCEPT".equals(r.kind) && r.ballot == 0 && ("T" + flow.genes.op).equals(Roles.labelOf(r))) { pa = r; break; }
            String state = pa == null ? "PA unsent" : pa.sentAt >= now ? "PA sent at the crash (dropped)"
                         : "PA out, " + (pa.delivered.size() >= pa.sent.size() ? "all delivered" : pa.delivered.size() <= 1 ? "at most the local delivered" : "partly delivered");
            d.counts.merge("crash COORD gene slot " + flow.genes.crashAfter + ": " + state, 1, Integer::sum);
            d.counts.merge("crash COORD: " + state, 1, Integer::sum);
            // (measurement: whether the round of the crash's slot, or a later one, was already sent when the crash came)
            boolean slotSent = false;
            for (Round r : d.parts.rounds)
                if (r.flow.kind == Flow.Kind.COORD && r.ballot == 0 && ("T" + flow.genes.op).equals(Roles.labelOf(r)) && r.sentAt < now && d.slotOf(flow, r) >= flow.genes.crashAfter) { slotSent = true; break; }
            d.counts.merge("crash COORD slot " + flow.genes.crashAfter + ": its round " + (slotSent ? "sent before the crash" : "not sent before the crash"), 1, Integer::sum);
            // (measurement: the coordinator's last round on the wire at the crash, and how much of it the coordinator had heard)
            Round last = null;
            for (Round r : d.parts.rounds)
                if (r.flow.kind == Flow.Kind.COORD && r.ballot == 0 && ("T" + flow.genes.op).equals(Roles.labelOf(r)) && r.sentAt < now && (last == null || r.sentAt >= last.sentAt)) last = r;
            d.counts.merge("crash COORD last sent " + (last == null ? "none" : last.kind + ": heard " + heardAt(last, flow.genes.op, now)), 1, Integer::sum);
        }
        Id node = flow.genes.type == FlowType.COORD ? d.context.coordinator(flow.genes.op) : flow.startNode;
        if (flow.genes.crashNode && node != null)
            crashNode(flow, node, now);
        if (d.localEvents != null && node != null)
        {
            String kind = flow.genes.type == FlowType.COORD ? "c" : flow.genes.type == FlowType.REC ? "r" + flow.genes.index : "x";
            d.localEvents.accept(node, "T" + flow.genes.op + '.' + kind + ":CRASH");
        }
    }

    /**
     * the crash takes its node down (see {@link Schedule.FlowGenes#crashNode}): isolated as a node fault isolates, within
     * the same failure budget (else not, counted), healing at the drawn fraction of the interval after the crash (if any)
     */
    private void crashNode(ScheduleDirector.SFlow flow, Id node, long now)
    {
        if (d.isolated.containsKey(node) || !isWithinBudget(node))
        {
            d.counts.merge("crash node rejected", 1, Integer::sum);
            return;
        }
        d.isolated.put(node, now);
        if (d.localEvents != null) d.localEvents.accept(node, "ISOLATED");
        d.counts.merge("crash node " + flow.genes.type, 1, Integer::sum);
        if (Double.isNaN(flow.genes.crashHeal))
            return;
        // (a fault part already taken, so that its heal is pending as a node fault's is)
        ScheduleDirector.Step fault = d.new Step(null, ScheduleDirector.StepKind.NODE_FAULT, -1, 0);
        fault.done = true;
        fault.node = node;
        ScheduleDirector.Step heal = d.new Step(null, ScheduleDirector.StepKind.NODE_HEAL, -1, flow.genes.crashHeal);
        heal.ofFault = fault;
        fault.heal = heal;
        d.faults.add(fault);
        d.faults.add(heal);
    }
}
