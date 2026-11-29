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
import java.util.function.ToIntFunction;
import javax.annotation.Nullable;

import accord.api.Key;
import accord.impl.progresslog.Progress;
import accord.impl.progresslog.TxnStateKind;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.CheckStatus;
import accord.messages.MessageType;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.DirectedSimulation.ProgressLogChoice;
import accord.test.impl.directed.Plan.Status;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.test.impl.directed.ScenarioState.Control;
import accord.topology.Shard;

import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.Choice.Verb.RUN;

/**
 * Steering for a multi-shard plan stopped in PreAccept with {@link Plan.Shape#SINGLE} (see
 * {@link Plan#isMultiShardPreAcceptStop}), driving the {@code TxnStateKind.Waiting} progress log of a non-home shard to
 * invalidate the transaction concurrently with its recovery (cf. not-accept-precommitted, 154c05f50):
 * <ol>
 *   <li>a later transaction witnesses the plan on the non-home shard (see {@link Quorums}), so that replicas there
 *       that never received PreAccept register Waiting progress log entries for it;</li>
 *   <li>before recovery, we run such an entry ("waiting invalidate"), failing its FetchRoute and BeginInvalidation to
 *       PreAccepted replicas, so that BeginInvalidation succeeds on replicas without the definition, and its
 *       NotAccept(AcceptedInvalidate) round is sent (and held);</li>
 *   <li>recovery then runs, shaped to a quorum of each shard ({@link #holdsBeginRecovery}, {@link #shapeRecoveryAccept})
 *       and avoiding the invalidating node, while holding Commit/Read to an untouched home shard replica, so that it
 *       receives Apply with no promised ballot;</li>
 *   <li>once that replica has applied, we run a Waiting entry on a non-home replica that promised the invalidation
 *       ballot ("waiting precommit"), which learns the decision from the home shard and becomes PreCommitted; and then
 *       deliver the held NotAccept to it.</li>
 * </ol>
 */
class MultiShardWaiting
{
    final ScenarioState scenario;
    /** by plan: the non-home shard node on which a Waiting progress log entry was run to initiate invalidation */
    final @Nullable Id[] invalidatingFrom;
    /** by plan: whether a Waiting progress log entry has been run (after the home shard applied) to precommit a non-home replica */
    final boolean[] startedPrecommit;

    MultiShardWaiting(ScenarioState scenario)
    {
        this.scenario = scenario;
        this.invalidatingFrom = new Id[scenario.plans.size()];
        this.startedPrecommit = new boolean[scenario.plans.size()];
    }

    /**
     * @return true if the plan is a multi-shard stopped plan whose non-home shard has an invalidation in progress
     *         (see {@link #runWaitingProgressLog}), whose recovery we then shape
     */
    boolean isInvalidating(Plan plan)
    {
        return plan.isMultiShardPreAcceptStop() && hasInvalidationNotAccept(plan);
    }

    /**
     * @return the node whose Waiting progress log initiated the invalidation of the plan's transaction, if any
     */
    @Nullable Id invalidatingFrom(Plan plan)
    {
        return invalidatingFrom[plan.op];
    }

    /**
     * @return true if the recovery's BeginRecovery to {@code to} should be held while the transaction is invalidating:
     *         if {@code to} initiated the invalidation, or the recovery has already reached a quorum of its shards
     */
    boolean holdsBeginRecovery(Plan plan, PhaseState recovery, Id to)
    {
        return to.equals(invalidatingFrom[plan.op]) || hasShardRecoveryQuorum(plan, recovery, to);
    }

    /**
     * While the transaction is invalidating, deliver a recovery's Accept to only a slow quorum of each shard, and to
     * replicas that took part in its BeginRecovery first
     */
    Control shapeRecoveryAccept(Plan plan, PhaseState accept, Id to)
    {
        if (hasShardAcceptQuorum(plan, accept, to))
            return Control.HOLD;
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        PhaseState begin = state == null ? null : state.get(accept.ballot, Phase.BEGIN_RECOVERY);
        if (begin != null && !begin.delivered.contains(to) && !accept.ballot.node.equals(to))
        {
            for (Id id : accept.sent)
            {
                if ((begin.delivered.contains(id) || accept.ballot.node.equals(id))
                    && !scenario.isExcluded(plan, id)
                    && accept.isUndelivered(id))
                    return Control.HOLD;
            }
        }
        return Control.DELIVER;
    }

    /**
     * @return true if we should not yet initiate the planned recovery of the plan: before invalidating, until later
     *         conflicting transactions have no messages in flight; and once invalidating, until its NotAccept round has
     *         been sent (and its other messages delivered)
     */
    boolean defersRecovery(Plan plan)
    {
        if (!plan.isMultiShardPreAcceptStop())
            return false;
        if (invalidatingFrom[plan.op] == null && hasLaterInFlightMessages(plan))
            return true;
        return invalidatingFrom[plan.op] != null && !hasInvalidationNotAccept(plan) && scenario.hasInFlightMessages(plan);
    }

    /**
     * @return the decision to run a Waiting progress log entry for steps 2 ("waiting invalidate") or 4 ("waiting
     *         precommit") of the class comment, if one is due
     */
    @Nullable Decision runWaitingProgressLog(Choices choices)
    {
        for (Plan plan : scenario.plans)
        {
            if (!plan.isMultiShardPreAcceptStop() || plan.txnId == null || plan.txn == null)
                continue;
            Key homeKey = (Key) plan.txn.keys().get(0);
            if (hasInvalidationNotAccept(plan) && !startedPrecommit[plan.op] && hasHomeAppliedWithZeroBallot(plan))
            {
                Id applyTarget = zeroBallotTarget(plan);
                for (ProgressLogChoice choice : choices.progressLog)
                {
                    if (choice.runKind == TxnStateKind.Waiting && choice.progress == Progress.Queued
                        && plan.txnId.equals(choice.txnId) && !scenario.isolatedNodes.contains(choice.node())
                        && !choice.node().equals(applyTarget)
                        && !ownsKey(choice.commandStore, plan.txnId, homeKey)
                        && !wasInRecoveryAccept(plan, choice.node())
                        && hasPendingInvalidationNotAcceptTo(plan, choice.node()))
                    {
                        startedPrecommit[plan.op] = true;
                        return Decision.of(choice, RUN, "waiting precommit", plan);
                    }
                }
            }
            if (plan.status == Status.STOPPED && invalidatingFrom[plan.op] == null && scenario.recoveries.isDue(plan))
            {
                Set<Id> preAccepted = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
                for (ProgressLogChoice choice : choices.progressLog)
                {
                    if (choice.runKind == TxnStateKind.Waiting && choice.progress == Progress.Queued
                        && plan.txnId.equals(choice.txnId) && !scenario.isolatedNodes.contains(choice.node())
                        && !ownsKey(choice.commandStore, plan.txnId, homeKey)
                        && !preAccepted.contains(choice.node())
                        && canReachNonPreAcceptedQuorum(plan, preAccepted))
                    {
                        invalidatingFrom[plan.op] = choice.node();
                        return Decision.of(choice, RUN, "waiting invalidate", plan);
                    }
                }
            }
        }
        return null;
    }

    static boolean ownsKey(CommandStore store, TxnId txnId, Key key)
    {
        return store.unsafeGetRangesForEpoch().allAt(txnId.epoch()).contains(key.toUnseekable());
    }

    boolean canReachNonPreAcceptedQuorum(Plan plan, Set<Id> preAccepted)
    {
        for (int i = 1 ; i < plan.shards.size() ; ++i)
        {
            Shard shard = plan.shards.get(i);
            int available = 0;
            for (Id id : shard.nodes)
            {
                if (!preAccepted.contains(id) && !scenario.isolatedNodes.contains(id) && !scenario.isExcluded(plan, id))
                    ++available;
            }
            if (available >= shard.slowQuorumSize)
                return true;
        }
        return false;
    }

    /**
     * Decide what to do with a message concerning the plan's transaction, while we steer its invalidation and
     * precommit (steps 2 to 4 of the class comment)
     * @return how to control the message, or null if we have no opinion
     */
    @Nullable Control control(Plan plan, InFlight message, @Nullable PhaseState messageState)
    {
        if (plan.txnId == null || plan.shards.size() <= 1)
            return null;
        if (invalidatingFrom[plan.op] != null && !hasInvalidationNotAccept(plan))
        {
            boolean isRouteCheck = !message.isReply() && message.message() instanceof CheckStatus
                                   && ((CheckStatus) message.message()).includeInfo == CheckStatus.IncludeInfo.Route;
            boolean isBeginInv = messageState != null && !message.isReply() && messageState.phase == Phase.BEGIN_INVALIDATION;
            if (isRouteCheck || isBeginInv)
            {
                Set<Id> preAccepted = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
                return preAccepted.contains(message.dst()) ? (message.permits(FAIL) ? Control.FAIL : Control.HOLD) : Control.DELIVER;
            }
        }
        if (!hasInvalidationNotAccept(plan))
            return null;

        if (messageState != null && !message.isReply() && messageState.phase == Phase.NOT_ACCEPT
            && isInvalidationBallot(plan, messageState.ballot))
        {
            if (hasPreCommittedReplica(plan, message.dst()))
                return Control.DELIVER;
            if (!startedPrecommit[plan.op] || hasInFlightNonPhaseMessages(plan) || !hasHomeAppliedWithZeroBallot(plan))
                return Control.HOLD;
            return Control.DELIVER;
        }
        if (!message.isReply() && message.message() instanceof CheckStatus
            && ((CheckStatus) message.message()).bumpBallot != null)
        {
            Set<Id> preAccepted = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
            if (!preAccepted.contains(message.dst()))
                return message.permits(FAIL) ? Control.FAIL : Control.HOLD;
            return Control.DELIVER;
        }
        if (!message.isReply() && message.message() instanceof CheckStatus
            && ((CheckStatus) message.message()).includeInfo == CheckStatus.IncludeInfo.All)
        {
            if (!hasZeroBallotApplied(plan, message.dst()) && hasHomeAppliedWithZeroBallot(plan))
                return message.permits(FAIL) ? Control.FAIL : Control.HOLD;
            return Control.DELIVER;
        }
        if (!message.isReply() && message.message().type() == MessageType.StandardMessage.INFORM_DURABLE_REQ
            && (!startedPrecommit[plan.op] || hasInFlightWaitingMessages(plan)))
            return Control.HOLD;
        if (messageState != null && !message.isReply() && !scenario.isOriginal(plan, message)
            && !isInvalidationBallot(plan, messageState.ballot)
            && (messageState.phase == Phase.COMMIT || messageState.phase == Phase.READ || messageState.phase == Phase.APPLY))
        {
            Id applyTarget = zeroBallotTarget(plan);
            if (message.dst().equals(applyTarget))
            {
                if (messageState.phase == Phase.COMMIT || messageState.phase == Phase.READ)
                    return Control.HOLD;
            }
            else if (!wasInRecoveryAccept(plan, message.dst()) && hasPendingInvalidationNotAcceptTo(plan, message.dst()))
            {
                return Control.HOLD;
            }
        }
        return null;
    }

    @Nullable Id zeroBallotTarget(Plan plan)
    {
        if (plan.shards == null || plan.shards.isEmpty())
            return null;
        for (Id id : plan.shards.get(0).nodes)
        {
            if (!scenario.isolatedNodes.contains(id) && !scenario.isExcluded(plan, id)
                && !wasInRecoveryAccept(plan, id) && !id.equals(invalidatingFrom[plan.op]))
                return id;
        }
        return null;
    }

    boolean hasInFlightWaitingMessages(Plan plan)
    {
        return scenario.anyInFlightFor(plan, m -> {
            PhaseState state = scenario.model.stateOf(m);
            if (state == null || state.phase == Phase.OTHER)
                return true;
            return state.phase == Phase.NOT_ACCEPT && isInvalidationBallot(plan, state.ballot) && hasPreCommittedReplica(plan, m.dst());
        });
    }

    boolean isInvalidationBallot(Plan plan, Ballot ballot)
    {
        if (plan.txnId == null || ballot.equals(Ballot.ZERO))
            return false;
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        return state != null && state.get(ballot, Phase.BEGIN_INVALIDATION) != null;
    }

    boolean hasInvalidationNotAccept(Plan plan)
    {
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        return state != null && state.hasSentInvalidation(Phase.NOT_ACCEPT);
    }

    boolean hasPendingInvalidationNotAcceptTo(Plan plan, Id dst)
    {
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        if (state == null)
            return false;
        for (Ballot ballot : state.ballots())
        {
            if (!isInvalidationBallot(plan, ballot))
                continue;
            PhaseState notAccept = state.get(ballot, Phase.NOT_ACCEPT);
            if (notAccept != null && notAccept.sent.contains(dst)
                && notAccept.isUndelivered(dst))
                return true;
        }
        return false;
    }

    boolean hasPreCommittedReplica(Plan plan, Id nodeId)
    {
        Node node = scenario.simulation.nodes().get(nodeId);
        return node != null && plan.txnId != null
               && LocalCommands.find(node, plan.txnId, c -> c.status() == accord.primitives.Status.PreCommitted) != null;
    }

    boolean hasZeroBallotApplied(Plan plan, Id nodeId)
    {
        Node node = scenario.simulation.nodes().get(nodeId);
        return node != null && plan.txnId != null
               && LocalCommands.find(node, plan.txnId, c -> c.hasBeen(accord.primitives.Status.Applied) && c.promised().equals(Ballot.ZERO)) != null;
    }

    boolean hasHomeAppliedWithZeroBallot(Plan plan)
    {
        if (plan.shards == null || plan.shards.isEmpty())
            return false;
        for (Id id : plan.shards.get(0).nodes)
        {
            if (!scenario.isolatedNodes.contains(id) && hasZeroBallotApplied(plan, id))
                return true;
        }
        return false;
    }

    /**
     * @return true if a message concerning the plan's transaction that belongs to no protocol phase we model (e.g.
     *         CheckStatus, or another progress log fetch) is in flight
     */
    boolean hasInFlightNonPhaseMessages(Plan plan)
    {
        return scenario.anyInFlightFor(plan, m -> {
            PhaseState state = scenario.model.stateOf(m);
            return state == null || state.phase == Phase.OTHER;
        });
    }

    boolean wasInRecoveryAccept(Plan plan, Id nodeId)
    {
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        if (state == null)
            return false;
        for (Ballot ballot : state.ballots())
        {
            if (ballot.equals(Ballot.ZERO) || isInvalidationBallot(plan, ballot))
                continue;
            if (ballot.node.equals(nodeId))
                return true;
            PhaseState begin = state.get(ballot, Phase.BEGIN_RECOVERY);
            if (begin != null && begin.delivered.contains(nodeId))
                return true;
            PhaseState accept = state.get(ballot, Phase.ACCEPT);
            if (accept != null && accept.delivered.contains(nodeId))
                return true;
        }
        return false;
    }

    private static boolean hasShardRecoveryQuorum(Plan plan, PhaseState recovery, Id to)
    {
        return hasShardQuorum(plan, recovery, to, shard -> shard.recoveryQuorumSize);
    }

    private static boolean hasShardAcceptQuorum(Plan plan, PhaseState accept, Id to)
    {
        return hasShardQuorum(plan, accept, to, shard -> shard.slowQuorumSize);
    }

    /**
     * @return true if, for every shard of the plan containing {@code to}, the phase's coordinator (which processes its
     *         own request locally) and the replicas it was delivered to without failure are at least {@code quorumSize}
     */
    private static boolean hasShardQuorum(Plan plan, PhaseState state, Id to, ToIntFunction<Shard> quorumSize)
    {
        for (Shard shard : plan.shards)
        {
            if (!shard.contains(to))
                continue;
            if (state.reached(shard) < quorumSize.applyAsInt(shard))
                return false;
        }
        return true;
    }

    boolean hasLaterInFlightMessages(Plan plan)
    {
        for (int i = plan.op + 1 ; i < scenario.plans.size() ; ++i)
        {
            Plan later = scenario.plans.get(i);
            if (later.sharesKey(plan) && scenario.hasInFlightMessages(later))
                return true;
        }
        return false;
    }
}
