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

import java.util.List;
import javax.annotation.Nullable;

import accord.coordinate.SynchronousRecoverAwait;
import accord.impl.LocalDelivery;
import accord.impl.progresslog.DefaultProgressLog;
import accord.impl.progresslog.Progress;
import accord.impl.progresslog.TxnStateKind;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.RecoverAwait;
import accord.primitives.Ballot;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.Plan.Status;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.SLOW;

/**
 * Steering for recoveries that await another transaction's decision (via {@link SynchronousRecoverAwait}, i.e.
 * Recover's simpleWait or awaitSupersedingCoord): once any RecoverAwait messages in flight have been delivered, mark
 * the awaiting callbacks slow (and fire their local slow timeouts) so that the await fans out across replicas, and
 * any replica that has already reached the awaited state may answer ({@link #fanOut}); and hold the replies of an
 * earlier transaction's recovery Accept so that a later transaction's recovery may await it ({@link #holdsAcceptReply}).
 */
class RecoverAwaitFanOut
{
    final ScenarioState scenario;

    RecoverAwaitFanOut(ScenarioState scenario)
    {
        this.scenario = scenario;
    }

    /**
     * When an earlier transaction's recovery proposes (in Accept) an executeAt after a later conflicting transaction
     * that is also recovering (or due to recover), hold the Accept round's replies once it has resolved, so that the
     * later transaction's recovery may observe the earlier one as AcceptedSlow (and so await it, fanning out
     * RecoverAwait) before the replies cause it to commit
     * @return true if the reply should be held
     */
    boolean holdsAcceptReply(Plan plan, PhaseState messageState)
    {
        if (messageState.phase != Phase.ACCEPT || messageState.executeAt == null || !messageState.isResolved())
            return false;

        for (Plan other : scenario.plans)
        {
            if (other != plan && other.sharesKey(plan)
                && (other.status == Status.RECOVERING || (other.status == Status.STOPPED && scenario.recoveries.isDue(other) && scenario.recoveries.mayStart(other.txnId)))
                && other.txnId != null && plan.txnId.compareTo(other.txnId) < 0 && messageState.executeAt.compareTo(other.txnId) > 0)
            {
                if ((other.status == Status.STOPPED)
                    || (!scenario.hasFinishedBeginRecovery(other) && (scenario.hasInFlightMessages(other) || hasQueuedHomeProgressLog(other)))
                    || (scenario.recoveries.isAwaiting(other.txnId) && hasPendingRecoverAwaitFanOut())
                    || (!scenario.recoveries.isAwaiting(other.txnId) && !scenario.recoveries.hasCommittedOrInvalidated(other.txnId) && scenario.hasInFlightMessages(other)))
                    return true;
            }
        }
        return false;
    }

    /**
     * When a recovery is awaiting another transaction (via {@link SynchronousRecoverAwait}), fan the await out across
     * replicas once any in-flight {@link RecoverAwait} messages have been delivered, so that any replica that has
     * already reached the awaited state may answer
     */
    @Nullable Decision fanOut(Choices choices, List<InFlight> deliverable)
    {
        if (!scenario.recoveries.isAnyAwaiting() || isEarlierRecoveryPreparingAccept())
            return null;

        for (InFlight message : deliverable)
        {
            if (message.message() instanceof RecoverAwait || message.message() instanceof RecoverAwait.RecoverAwaitOk)
                return Decision.of(message, DELIVER, "deliver recover await");
        }
        for (DirectedTimeouts.LocalTimeout timeout : choices.timeouts)
        {
            if (scenario.isolatedNodes.contains(timeout.node()))
                continue;
            if (isRecoverAwaitLocalTimeout(timeout))
                return Decision.of(timeout, FIRE, "recover await local slow");
        }
        for (DirectedNetwork.AwaitingReply awaiting : choices.awaitingReplies)
        {
            if (awaiting.isSlow() || !(awaiting.callback() instanceof SynchronousRecoverAwait))
                continue;
            boolean inFlight = false;
            for (InFlight message : choices.messages)
            {
                if (message.awaiting() == awaiting) { inFlight = true; break; }
            }
            if (!inFlight)
                return Decision.of(awaiting, SLOW, "recover await slow");
        }
        return null;
    }

    boolean hasDeliveredRecoveryAccept(Plan plan)
    {
        ProtocolModel.TxnState txnState = scenario.stateOf(plan);
        if (txnState == null)
            return false;
        if (txnState.hasSentRecovery(Phase.NOT_ACCEPT, Phase.COMMIT, Phase.READ, Phase.APPLY, Phase.COMMIT_INVALIDATE))
            return true;
        Ballot ballot = txnState.ballots().isEmpty() ? Ballot.ZERO : txnState.ballots().last();
        if (ballot.equals(Ballot.ZERO))
            return false;
        PhaseState accept = txnState.get(ballot, Phase.ACCEPT);
        return accept != null && !accept.sent.isEmpty()
               && accept.isResolved();
    }

    boolean isEarlierRecoveryPreparingAccept()
    {
        for (Plan awaiting : scenario.plans)
        {
            if (awaiting.txnId == null || !scenario.recoveries.isAwaiting(awaiting.txnId))
                continue;
            for (Plan other : scenario.plans)
            {
                if (other == awaiting || !other.sharesKey(awaiting) || !other.hasStopped()
                    || other.controlling != Phase.PRE_ACCEPT
                    || other.txnId == null || other.txnId.compareTo(awaiting.txnId) >= 0)
                    continue;
                if (other.status == Status.STOPPED && scenario.recoveries.isDue(other))
                    return true;
                if (other.status == Status.RECOVERING && !hasDeliveredRecoveryAccept(other) && scenario.hasInFlightMessages(other))
                    return true;
            }
        }
        return false;
    }

    boolean hasPendingRecoverAwaitFanOut()
    {
        if (!scenario.recoveries.isAnyAwaiting())
            return false;
        for (InFlight message : scenario.simulation.network().inFlight())
        {
            if (message.message() instanceof RecoverAwait.RecoverAwaitOk)
                return true;
            if (message.message() instanceof RecoverAwait)
            {
                Plan plan = scenario.planFor(message);
                if (!scenario.isolatedNodes.contains(message.dst()) && (plan == null || (!scenario.isExcluded(plan, message.dst()) && !scenario.isLagged(plan, message))))
                    return true;
            }
        }
        for (DirectedTimeouts.LocalTimeout timeout : scenario.simulation.timeouts)
        {
            if (!scenario.isolatedNodes.contains(timeout.node()) && isRecoverAwaitLocalTimeout(timeout))
                return true;
        }
        for (DirectedNetwork.AwaitingReply awaiting : scenario.simulation.network().awaitingReplies())
        {
            if (!awaiting.isSlow() && awaiting.callback() instanceof SynchronousRecoverAwait)
                return true;
        }
        return false;
    }

    static boolean isRecoverAwaitLocalTimeout(DirectedTimeouts.LocalTimeout timeout)
    {
        if (!(timeout.timeout() instanceof LocalDelivery.LocalTimeout))
            return false;
        LocalDelivery<?>.LocalTimeout local = (LocalDelivery<?>.LocalTimeout) timeout.timeout();
        if (!(local.callback() instanceof SynchronousRecoverAwait))
            return false;
        return local.isSlow() || !((SynchronousRecoverAwait) local.callback()).isSlow(timeout.node());
    }

    boolean hasQueuedHomeProgressLog(Plan plan)
    {
        if (plan.txnId == null || plan.recoveringFrom.isEmpty())
            return false;
        for ( Id id : plan.recoveringFrom)
        {
            if (scenario.isolatedNodes.contains(id))
                continue;
            Node node = scenario.simulation.nodes().get(id);
            for (CommandStore store : node.commandStores().all())
            {
                DefaultProgressLog.ImmutableView view = ((DefaultProgressLog) store.unsafeProgressLog()).immutableView();
                while (view.advance())
                {
                    if (plan.txnId.equals(view.txnId()) && view.timerScheduledAt(TxnStateKind.Home) != null && view.homeProgress() == Progress.Queued)
                        return true;
                }
            }
        }
        return false;
    }
}
