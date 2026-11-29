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

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import accord.api.BranchEventListener.Branch;
import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.Plan.Status;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;

/**
 * Tracks the recoveries in progress in a {@link Scenario} (from the protocol's branch events, see
 * {@link accord.api.BranchEventListener}), and decides when recovery of a plan's transaction is due, when a competing
 * recovery should begin, and whether any recovery may begin at all (see {@link Genome#competingRecoveries}).
 * Which node recovers is decided by {@link Scenario}.
 */
class Recoveries
{
    final List<Plan> plans;
    final ProtocolModel model;
    final boolean singleRecovery;
    /** the number of recoveries in progress for each transaction */
    private final Map<TxnId, Integer> active = new HashMap<>();
    /** transactions with an active recovery awaiting the decision of another transaction */
    private final Set<TxnId> awaiting = new HashSet<>();
    /** set when stalled with no other option, to permit recoveries regardless of {@link #singleRecovery} */
    private boolean ignoreLimit;

    Recoveries(List<Plan> plans, ProtocolModel model, boolean singleRecovery)
    {
        this.plans = plans;
        this.model = model;
        this.singleRecovery = singleRecovery;
    }

    void onBranch(Branch branch, TxnId txnId)
    {
        switch (branch)
        {
            case RECOVERY_STARTED: active.merge(txnId, 1, Integer::sum); break;
            case RECOVERY_STOPPED:
            {
                int remaining = active.merge(txnId, -1, Integer::sum);
                if (remaining <= 0)
                {
                    active.remove(txnId);
                    awaiting.remove(txnId);
                }
                break;
            }
            case RECOVER_AWAIT_SIMPLE:
            case RECOVER_AWAIT_COORD_REJECTS:
                if (active.containsKey(txnId))
                    awaiting.add(txnId);
                break;
            case RECOVER_AWAITED_ACCEPT:
            case RECOVER_AWAITED_REJECT:
                awaiting.remove(txnId);
                break;
        }
    }

    @Override
    public String toString()
    {
        return "active=" + active + " awaiting=" + awaiting;
    }

    boolean isAnyActive()
    {
        return !active.isEmpty();
    }

    boolean isActive(TxnId txnId)
    {
        return active.containsKey(txnId);
    }

    boolean isAnyAwaiting()
    {
        return !awaiting.isEmpty();
    }

    boolean isAwaiting(TxnId txnId)
    {
        return awaiting.contains(txnId);
    }

    /**
     * @return true if recoveries are currently limited (see {@link #mayStart})
     */
    boolean isLimited()
    {
        return !ignoreLimit && !active.isEmpty();
    }

    /**
     * @return the result of {@code supplier}, ignoring the limit on recoveries while it runs
     */
    <T> T ignoringLimit(Supplier<T> supplier)
    {
        ignoreLimit = true;
        try { return supplier.get(); }
        finally { ignoreLimit = false; }
    }

    /**
     * @return true if we may run a progress log entry that may initiate the first recovery of {@code txnId}
     */
    boolean mayStart(TxnId txnId)
    {
        if (ignoreLimit)
            return true;
        if (active.containsKey(txnId))
            return false;
        if (!singleRecovery || active.isEmpty())
            return true;
        for (TxnId activeId : active.keySet())
        {
            if (!isSettledOrAwaiting(activeId, txnId))
                return false;
        }
        return true;
    }

    /**
     * @return true if we may initiate a planned competing recovery of {@code plan}
     */
    boolean mayStartCompeting(Plan plan)
    {
        if (ignoreLimit || active.isEmpty())
            return true;
        for (TxnId activeId : active.keySet())
        {
            if (activeId.equals(plan.txnId))
                continue;
            if (!isSettledOrAwaiting(activeId, plan.txnId))
                return false;
        }
        return true;
    }

    private boolean isSettledOrAwaiting(TxnId activeId, @Nullable TxnId startingId)
    {
        if (awaiting.contains(activeId))
            return true;
        for (Plan plan : plans)
        {
            if (activeId.equals(plan.txnId) && plan.isRacing() && isRaceTriggered(plan))
                return true;
        }
        return startingId != null && activeId.compareTo(startingId) < 0 ? hasDecided(activeId) : hasCommittedOrInvalidated(activeId);
    }

    /**
     * @return true if a recovery of {@code txnId} has already reached its Accept, NotAccept, Commit, Read, Apply or CommitInvalidate phase
     */
    boolean hasDecided(TxnId txnId)
    {
        ProtocolModel.TxnState state = model.get(txnId);
        return state != null && (state.hasRecoveryPassedBegin()
                                 || state.hasSentOriginal(Phase.COMMIT_INVALIDATE));
    }

    /**
     * @return true if a recovery of {@code txnId} has already reached its Commit, Read, Apply or CommitInvalidate phase
     */
    boolean hasCommittedOrInvalidated(TxnId txnId)
    {
        ProtocolModel.TxnState state = model.get(txnId);
        return state != null && (state.hasSentRecovery(Phase.COMMIT, Phase.READ, Phase.APPLY, Phase.COMMIT_INVALIDATE)
                                 || state.hasSentOriginal(Phase.COMMIT_INVALIDATE));
    }

    /**
     * @return true if the plan's later conflicting transactions have reached the point at which this plan should recover
     */
    boolean isDue(Plan plan)
    {
        int settled = 0, remaining = 0;
        for (int i = plan.op + 1 ; i < plans.size() ; ++i)
        {
            ++remaining;
            Plan later = plans.get(i);
            if (isAwaitingRecoveryOf(later, plan))
            {
                if (hasReachedGatedPhase(later, plan))
                    ++settled;
            }
            else if (later.stop && ((plan.recoverAfter > 0 && (plan.txnId == null || later.txnId == null || plan.txnId.compareTo(later.txnId) < 0 || later.controlling != Phase.COMMIT))
                                    || (plan.txnId != null && later.txnId != null && later.txnId.compareTo(plan.txnId) < 0 && later.controlling == Phase.COMMIT)))
            {
                if (later.status == Status.COMPLETE || later.result != null || isAwaiting(later.txnId)
                    || (later.isRacing() && isRaceTriggered(later))
                    || (later.txnId != null && plan.txnId != null && later.txnId.compareTo(plan.txnId) < 0 ? hasDecided(later.txnId) : hasCommittedOrInvalidated(later.txnId)))
                    ++settled;
            }
            else if (later.isAtLeast(Status.SETTLED) || (plan.recoverAfter == 0 && plan.controlling != Phase.PRE_ACCEPT))
            {
                ++settled;
            }
        }
        return settled >= remaining;
    }

    private static boolean isAwaitingRecoveryOf(Plan later, Plan plan)
    {
        for (Plan.Gate gate : later.gates)
        {
            if (gate.other == plan.op && (gate.event.isOfRecovery() || gate.event == Plan.GateEvent.COMPLETE))
                return true;
        }
        return false;
    }

    private boolean hasReachedGatedPhase(Plan later, Plan plan)
    {
        if (later.status == Status.PENDING)
            return later.submitAfter == Plan.SubmitAfter.PREVIOUS_COMPLETE;
        if (later.isAtLeast(Status.SETTLED))
            return true;
        if (later.txnId == null)
            return false;
        ProtocolModel.TxnState state = model.get(later.txnId);
        if (state == null)
            return false;
        for (Plan.Gate gate : later.gates)
        {
            if (gate.other != plan.op)
                continue;
            if (gate.phase == Phase.PRE_ACCEPT || gate.isRecoveryStart())
                return true;
            if (state.get(Ballot.ZERO, gate.phase) != null)
                return true;
            if (gate.phase == Phase.COMMIT && state.get(Ballot.ZERO, Phase.ACCEPT) != null)
                return true;
        }
        return false;
    }

    /**
     * @return true if a further competing recovery of the plan should begin (see {@link Plan.RaceTrigger})
     */
    boolean isRaceTriggered(Plan plan)
    {
        Ballot ballot = firstBallot(plan);
        if (ballot == null)
            return false;
        switch (plan.raceTrigger)
        {
            default: throw new AssertionError();
            case CONCURRENT:
            {
                PhaseState begin = model.get(plan.txnId).get(ballot, Phase.BEGIN_RECOVERY);
                return begin != null && (!begin.delivered.isEmpty() || begin.sent.isEmpty());
            }
            case AFTER_FIRST_BEGIN:
            {
                PhaseState begin = model.get(plan.txnId).get(ballot, Phase.BEGIN_RECOVERY);
                return begin != null && !begin.sent.isEmpty()
                       && begin.isResolved();
            }
            case AFTER_FIRST_ACCEPT:
            {
                ProtocolModel.TxnState txnState = model.get(plan.txnId);
                PhaseState accept = txnState.get(ballot, Phase.ACCEPT);
                if (accept == null) accept = txnState.get(ballot, Phase.NOT_ACCEPT);
                if (accept != null)
                    return !accept.delivered.isEmpty() || accept.isAllDropped();
                return txnState.get(ballot, Phase.COMMIT) != null || txnState.get(ballot, Phase.COMMIT_INVALIDATE) != null;
            }
        }
    }

    /**
     * @return the first recovery's ballot, if it has been observed
     */
    @Nullable Ballot firstBallot(Plan plan)
    {
        ProtocolModel.TxnState state = model.get(plan.txnId);
        if (state == null || plan.recoveringFrom.isEmpty())
            return null;

        Id first = plan.recoveringFrom.get(0);
        for (Ballot ballot : state.ballots())
        {
            if (!ballot.equals(Ballot.ZERO) && ballot.node.equals(first))
                return ballot;
        }
        return null;
    }
}
