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

import java.util.Set;
import javax.annotation.Nullable;

import accord.coordinate.ExecuteTxn;
import accord.local.Node.Id;
import accord.messages.ReadTxnData;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.test.impl.directed.ScenarioState.Control;
import accord.topology.Shard;

/**
 * Steering for a stopped plan whose privileged coordinator reaches a minimal fast quorum in PreAccept, but whose final
 * PreAcceptOk reply is held until recovery has contacted the coordinator (see {@link Plan#holdsFinalPreAcceptReply}),
 * so that the coordinator promises the recovery ballot while still able to attempt its fast path commit
 * (ExecuteTxn.LocalExecute) once the held reply is delivered. We then:
 *  - shape recovery to include the coordinator, and a recovery quorum of replicas that did not witness PreAccept,
 *    leaving a replica that did witness it with no promised ballot ({@link #shapeRecovery});
 *  - hold the final reply, and recovery's Accept/NotAccept, until recovery has decided ({@link #holdsFinalReply},
 *    {@link #hasPending});
 *  - if the plan leaks, fire the coordinator's LocalExecute timeout before its local commit completes
 *    ({@link #shouldYield}), and deliver its leaked Commit/Apply to the untouched replica ({@link #controlLeak}).
 */
class LateFastPath
{
    final ScenarioState scenario;

    LateFastPath(ScenarioState scenario)
    {
        this.scenario = scenario;
    }

    /**
     * @return true if the final PreAcceptOk reply of the plan's minimal fast quorum should be held from its stopped
     *         coordinator, as recovery has yet to decide
     */
    boolean holdsFinalReply(Plan plan)
    {
        if (!plan.holdsFinalPreAcceptReply() || scenario.quorums.hasAllReplies(plan, Phase.PRE_ACCEPT))
            return false;
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        return state == null || !state.hasRecoveryDecided();
    }

    /**
     * Decide what to do with a message of the next phase leaked by the plan's stopped coordinator, once recovery has
     * decided: drop its reads, and deliver its Commit or Apply first to a replica that witnessed its PreAccept but
     * not its recovery (which so has promised no ballot)
     * @return how to control the message, or null to deliver it
     */
    @Nullable Control controlLeak(Plan plan, InFlight message)
    {
        if (!plan.holdsFinalPreAcceptReply())
            return null;
        if (message.message() instanceof ReadTxnData)
            return Control.DROP;
        if (!isPreferredLeakTarget(plan, message.dst()))
            return Control.HOLD;
        return null;
    }

    /**
     * @return true if draining local work should pause once {@code timeout} is registered (see
     *         {@link DirectedSimulation.Director#shouldYieldOnTimeout}), so that we may fire the LocalExecute timeout of
     *         a stopped coordinator that leaks, before its local fast path commit completes
     */
    boolean shouldYield(DirectedTimeouts.LocalTimeout timeout)
    {
        Plan plan = localExecuteTimeoutPlan(timeout);
        return plan != null && plan.holdsFinalPreAcceptReply() && plan.hasStopped() && plan.leak > 0;
    }

    /**
     * @return the plan whose coordinator registered {@code timeout} for its local execution (ExecuteTxn.LocalExecute), if any
     */
    @Nullable Plan localExecuteTimeoutPlan(DirectedTimeouts.LocalTimeout timeout)
    {
        if (!(timeout.timeout() instanceof ExecuteTxn.LocalExecute))
            return null;
        TxnId txnId = ((ExecuteTxn.LocalExecute) timeout.timeout()).primaryTxnId();
        return txnId == null ? null : scenario.byTxnId.get(txnId);
    }

    /**
     * @return true if the plan's late fast path may yet act: its final PreAcceptOk reply is still to be delivered, its
     *         leaked Commit/Read/Apply are in flight, or its LocalExecute timeout is registered
     */
    boolean hasPending(Plan plan)
    {
        if (!plan.holdsFinalPreAcceptReply() || plan.txnId == null || plan.leaked >= plan.leak)
            return false;
        for (InFlight m : scenario.simulation.network().inFlight())
        {
            if (!scenario.isOriginal(plan, m))
                continue;
            PhaseState state = scenario.model.stateOf(m);
            if (state == null)
                continue;
            if (m.isReply() && state.phase == Phase.PRE_ACCEPT && !scenario.quorums.hasAllReplies(plan, Phase.PRE_ACCEPT))
                return true;
            if (!m.isReply() && !(m.message() instanceof ReadTxnData) && !scenario.isExcluded(plan, m.dst())
                && (state.phase == Phase.COMMIT || state.phase == Phase.READ || state.phase == Phase.APPLY))
                return true;
        }
        for (DirectedTimeouts.LocalTimeout timeout : scenario.simulation.timeouts)
        {
            if (localExecuteTimeoutPlan(timeout) == plan)
                return true;
        }
        return false;
    }

    /**
     * @return true if {@code dst} witnessed the plan's PreAccept but no recovery, or no such replica has a leaked
     *         message of the next phase in flight
     */
    boolean isPreferredLeakTarget(Plan plan, Id dst)
    {
        Set<Id> knowledgeable = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
        if (knowledgeable.contains(dst) && !hasReceivedRecovery(plan, dst))
            return true;
        for (InFlight m : scenario.simulation.network().inFlight())
        {
            if (!m.isReply() && scenario.isOriginal(plan, m) && !(m.message() instanceof ReadTxnData) && !scenario.isExcluded(plan, m.dst()))
            {
                PhaseState state = scenario.model.stateOf(m);
                if (state != null && (state.phase == Phase.COMMIT || state.phase == Phase.READ || state.phase == Phase.APPLY)
                    && knowledgeable.contains(m.dst()) && !hasReceivedRecovery(plan, m.dst()))
                    return false;
            }
        }
        return true;
    }

    /**
     * @return true if {@code node} coordinated, or was delivered any round of, a recovery of the plan's transaction
     */
    boolean hasReceivedRecovery(Plan plan, Id node)
    {
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        if (state == null)
            return false;
        for (Ballot ballot : state.ballots())
        {
            if (ballot.equals(Ballot.ZERO))
                continue;
            if (ballot.node.equals(node))
                return true;
            for (Phase p : new Phase[] { Phase.BEGIN_RECOVERY, Phase.ACCEPT, Phase.NOT_ACCEPT, Phase.COMMIT, Phase.COMMIT_INVALIDATE })
            {
                PhaseState ps = state.get(ballot, p);
                if (ps != null && ps.delivered.contains(node))
                    return true;
            }
        }
        return false;
    }

    /**
     * Order a recovery's BeginRecovery delivery so that it reaches the coordinator and a recovery quorum of the home
     * shard, preferring replicas that did not witness PreAccept; then hold the remainder while the late fast path is
     * pending (see {@link #hasPending})
     */
    Control shapeRecovery(Plan plan, PhaseState recovery, Id to)
    {
        Shard shard = plan.shards.get(0);
        Id coordinator = plan.txnId.node;
        boolean coordinatorContacted = recovery.ballot.node.equals(coordinator)
                                       || recovery.isDeliveredWithoutFailure(coordinator);
        int activeDelivered = recovery.reached(shard);
        if (coordinatorContacted && activeDelivered >= shard.recoveryQuorumSize)
            return hasPending(plan) ? Control.HOLD : Control.DELIVER;

        if (to.equals(coordinator))
            return Control.DELIVER;

        if (!coordinatorContacted && activeDelivered + 1 >= shard.recoveryQuorumSize && !scenario.isExcluded(plan, coordinator)
            && recovery.sent.contains(coordinator) && !recovery.failed.contains(coordinator) && !recovery.dropped.contains(coordinator))
            return Control.HOLD;

        Set<Id> knowledgeable = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
        if (knowledgeable.contains(to))
        {
            for (Id id : recovery.sent)
            {
                if (!id.equals(coordinator) && !knowledgeable.contains(id) && !scenario.isExcluded(plan, id)
                    && recovery.isUndelivered(id))
                    return Control.HOLD;
            }
        }
        return Control.DELIVER;
    }
}
