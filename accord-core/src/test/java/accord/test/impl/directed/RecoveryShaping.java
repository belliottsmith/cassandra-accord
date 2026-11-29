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
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.Plan.RecoveryShape;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.test.impl.directed.ScenarioState.Control;
import accord.topology.Shard;

/**
 * Shapes the recovery of a stopped plan: the order in which its BeginRecovery requests are delivered relative to the
 * replicas that witnessed the plan's controlled phase (or a conflicting plan), so that the recovery quorum has more
 * or less knowledge of the transaction ({@link Plan.RecoveryShape}, {@link #shapeRecovery}); which replicas its Accept
 * round reaches first ({@link #shapeRecoveryAccept}); and, with competing recoveries, where the first recovery stops
 * ({@link Plan.RaceTrigger}, {@link #controlFirstRecovery}). Delegates to {@link LateFastPath} and
 * {@link MultiShardWaiting} for the plans they steer.
 */
class RecoveryShaping
{
    final ScenarioState scenario;
    final LateFastPath lateFastPath;
    final MultiShardWaiting multiShardWaiting;

    RecoveryShaping(ScenarioState scenario, LateFastPath lateFastPath, MultiShardWaiting multiShardWaiting)
    {
        this.scenario = scenario;
        this.lateFastPath = lateFastPath;
        this.multiShardWaiting = multiShardWaiting;
    }

    /**
     * When a plan has competing recoveries ({@code plan.recoverers > 1}), stop the first recovery at its
     * {@link Plan.RaceTrigger} so that a subsequent recovery supersedes it from a partial recovery state
     */
    @Nullable Control controlFirstRecovery(Plan plan, InFlight message, PhaseState messageState)
    {
        switch (messageState.phase)
        {
            default:
                return null;
            case COMMIT:
            case READ:
            case APPLY:
            case COMMIT_INVALIDATE:
                return ScenarioState.failOrDrop(message);
            case BEGIN_RECOVERY:
                if (plan.raceTrigger == Plan.RaceTrigger.AFTER_FIRST_BEGIN && message.isReply())
                    return Control.DROP;
                return null;
            case ACCEPT:
            case NOT_ACCEPT:
            {
                if (plan.raceTrigger == Plan.RaceTrigger.AFTER_FIRST_BEGIN || message.isReply())
                    return ScenarioState.failOrDrop(message);
                if (!messageState.delivered.isEmpty())
                    return ScenarioState.failOrDrop(message);
                Set<Id> preAccepted = scenario.quorums.delivered(plan, Phase.PRE_ACCEPT);
                Plan other = plan.conflicting();
                Set<Id> witnessedOther = other == null ? Set.of() : scenario.quorums.replicasOf(other, false);
                Id to = message.dst();
                int scoreTo = (preAccepted.contains(to) ? 0 : 2) + (witnessedOther.contains(to) ? 0 : 1);
                for (Id id : messageState.sent)
                {
                    if (id.equals(to) || scenario.isExcluded(plan, id) || !messageState.isUndelivered(id))
                        continue;
                    int scoreId = (preAccepted.contains(id) ? 0 : 2) + (witnessedOther.contains(id) ? 0 : 1);
                    if (scoreId > scoreTo)
                        return Control.HOLD;
                }
                return Control.DELIVER;
            }
        }
    }

    private Set<Id> replicasOfFirstRecovery(Plan plan)
    {
        Ballot firstBallot = scenario.recoveries.firstBallot(plan);
        if (firstBallot == null || plan.txnId == null)
            return Set.of();
        ProtocolModel.TxnState state = scenario.stateOf(plan);
        if (state == null)
            return Set.of();
        Set<Id> replicas = new TreeSet<>();
        replicas.add(firstBallot.node);
        for (Phase p : new Phase[] { Phase.ACCEPT, Phase.NOT_ACCEPT })
        {
            PhaseState ps = state.get(firstBallot, p);
            if (ps != null)
                replicas.addAll(ps.delivered);
        }
        return replicas;
    }

    /**
     * Order BeginRecovery delivery relative to the replicas that witnessed the controlled phase:
     *  - {@link RecoveryShape#MINIMAL_KNOWLEDGE}: hold knowledgeable replicas until others have replied (steers toward
     *    rejecting the fast path / missing prior phase);
     *  - {@link RecoveryShape#MAXIMAL_KNOWLEDGE}: hold non-knowledgeable replicas until knowledgeable replicas have
     *    replied (steers toward suspecting the fast path when a minority voted fast path).
     */
    Control shapeRecovery(Plan plan, PhaseState recovery, Id to)
    {
        if (plan.holdsFinalPreAcceptReply() && !plan.shards.isEmpty())
            return lateFastPath.shapeRecovery(plan, recovery, to);
        boolean hasInvalidationNotAccept = multiShardWaiting.isInvalidating(plan);
        if (hasInvalidationNotAccept && multiShardWaiting.holdsBeginRecovery(plan, recovery, to))
            return Control.HOLD;
        Control relative = shapeRelativeToOtherCoordinator(plan, recovery, to);
        if (relative != null)
            return relative;
        Plan other = plan.conflicting();
        Set<Id> knowledgeable = plan.phase == null || plan.txnId == null ? Set.of() : new TreeSet<>(scenario.quorums.delivered(plan, plan.controlling));
        Ballot firstBallot = plan.recoverers > 1 ? scenario.recoveries.firstBallot(plan) : null;
        boolean isCompetingRecovery = firstBallot != null && !recovery.ballot.equals(firstBallot);
        if (isCompetingRecovery && !knowledgeable.isEmpty())
            knowledgeable.addAll(replicasOfFirstRecovery(plan));
        boolean hasCommittedOther = other != null && plan.txnId != null && other.txnId.compareTo(plan.txnId) < 0
                                    && other.stop && (other.controlling == Phase.COMMIT || other.controlling == Phase.ACCEPT)
                                    && (knowledgeable.contains(other.txnId.node) || other.isolated.stream().anyMatch(knowledgeable::contains));
        if (plan.phase == null || plan.txnId == null || (plan.recoveryShape == RecoveryShape.NONE && !plan.hasAppliedLocally() && !hasCommittedOther && !isCompetingRecovery && !hasInvalidationNotAccept))
            return Control.DELIVER;

        boolean preferKnowledgeable = plan.recoveryShape == RecoveryShape.MAXIMAL_KNOWLEDGE || plan.hasAppliedLocally() || hasCommittedOther || isCompetingRecovery || hasInvalidationNotAccept;
        if (knowledgeable.contains(to) == preferKnowledgeable)
            return Control.DELIVER;

        for (Id id : recovery.sent)
        {
            if (knowledgeable.contains(id) == preferKnowledgeable
                && !scenario.isExcluded(plan, id)
                && recovery.isUnanswered(id))
                return Control.HOLD;
        }

        if (preferKnowledgeable && plan.controlling == Phase.PRE_ACCEPT)
        {
            // once knowledgeable replicas have replied, prefer non-electorate replicas (which do not cast fast-path
            // rejections) when suspecting a minority, or replicas that witnessed a conflicting transaction
            if (plan.isSuspectMinority() && isInFastPath(plan, to))
            {
                for (Id id : recovery.sent)
                {
                    if (!knowledgeable.contains(id) && !isInFastPath(plan, id)
                        && !scenario.isExcluded(plan, id)
                        && recovery.isUnanswered(id))
                        return Control.HOLD;
                }
            }
            if (other != null)
            {
                if (hasCommittedOther || (other.controlling == Phase.COMMIT && other.stop && !other.isolated.isEmpty()))
                {
                    Set<Id> acceptedOther = scenario.quorums.delivered(other, Phase.ACCEPT);
                    boolean preferTo = other.isolated.contains(to) || !acceptedOther.contains(to);
                    if (!preferTo)
                    {
                        for (Id id : recovery.sent)
                        {
                            if (!knowledgeable.contains(id) && (other.isolated.contains(id) || !acceptedOther.contains(id))
                                && (!plan.isSuspectMinority() || !isInFastPath(plan, id) == !isInFastPath(plan, to))
                                && !scenario.isExcluded(plan, id)
                                && recovery.isUnanswered(id))
                                return Control.HOLD;
                        }
                    }
                }
                else
                {
                    Set<Id> witnessedOther = scenario.quorums.replicasOf(other, false);
                    boolean preferWitnessed = plan.txnId.compareTo(other.txnId) < 0
                                              || (!plan.txnId.hasPrivilegedCoordinator() && plan.recoverers <= 1);
                    if (witnessedOther.contains(to) != preferWitnessed)
                    {
                        for (Id id : recovery.sent)
                        {
                            if (!knowledgeable.contains(id) && (witnessedOther.contains(id) == preferWitnessed)
                                && (!plan.isSuspectMinority() || !isInFastPath(plan, id) == !isInFastPath(plan, to))
                                && !scenario.isExcluded(plan, id)
                                && recovery.isUnanswered(id))
                                return Control.HOLD;
                        }
                    }
                }
            }
        }
        return Control.DELIVER;
    }

    private static boolean isInFastPath(Plan plan, Id node)
    {
        for (Shard shard : plan.shards)
        {
            if (shard.contains(node) && shard.isInFastPath(node))
                return true;
        }
        return false;
    }

    /**
     * Order the delivery of a recovery's Accept round: when it proposes an executeAt after a conflicting transaction's
     * TxnId, deliver to replicas that did not witness the conflicting transaction first, so that the Accept quorum
     * knows as little of it as possible
     */
    /**
     * @return HOLD if BeginRecovery to {@code to} should wait for the conflicting plan's coordinator to answer (if
     *         {@link Plan.OtherCoordinator#INCLUDE}) or, if {@code to} is that coordinator, for every other replica to
     *         answer (if {@link Plan.OtherCoordinator#AVOID}); else null, to shape as otherwise
     */
    private @Nullable Control shapeRelativeToOtherCoordinator(Plan plan, PhaseState recovery, Id to)
    {
        if (plan.otherCoordinator == Plan.OtherCoordinator.ANY)
            return null;
        Plan other = plan.conflicting();
        Id coordinator = other == null ? null : other.coordinatorNode;
        if (coordinator == null || recovery.ballot.node.equals(coordinator) || scenario.isExcluded(plan, coordinator)
            || !recovery.sent.contains(coordinator))
            return null;
        switch (plan.otherCoordinator)
        {
            default: throw new AssertionError();
            case INCLUDE:
                return !to.equals(coordinator) && recovery.isUnanswered(coordinator) ? Control.HOLD : null;
            case AVOID:
                if (!to.equals(coordinator))
                    return null;
                for (Id id : recovery.sent)
                {
                    if (!id.equals(coordinator) && !scenario.isExcluded(plan, id) && recovery.isUnanswered(id))
                        return Control.HOLD;
                }
                return null;
        }
    }

    Control shapeRecoveryAccept(Plan plan, PhaseState accept, Id to)
    {
        if (plan.txnId == null || accept.executeAt == null)
            return Control.DELIVER;
        if (multiShardWaiting.isInvalidating(plan))
            return multiShardWaiting.shapeRecoveryAccept(plan, accept, to);
        Plan other = plan.conflicting();
        if (other == null || accept.executeAt.compareTo(other.txnId) <= 0)
            return Control.DELIVER;

        Set<Id> witnessedOther = scenario.quorums.replicasOf(other, false);
        if (!witnessedOther.contains(to))
            return Control.DELIVER;

        for (Id id : accept.sent)
        {
            if (!witnessedOther.contains(id)
                && !scenario.isExcluded(plan, id)
                && accept.isUnanswered(id))
                return Control.HOLD;
        }
        return Control.DELIVER;
    }
}
