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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import accord.api.ProtocolModifiers.Faults;
import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.primitives.TxnId.FastPath;
import accord.test.impl.directed.Plan.CoordinatorOverlap;
import accord.test.impl.directed.Plan.QuorumOverlap;
import accord.test.impl.directed.Plan.Shape;
import accord.test.impl.directed.Plan.Target;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;
import accord.utils.RandomSource;

/**
 * Chooses which replicas the original coordinator's requests for a {@link Plan}'s controlled phase should reach: a
 * {@link Quota} of eligible replicas per shard (e.g. a fast quorum of the electorate, for {@link Target#FAST}), and
 * among them those we prefer, i.e. those with the least knowledge of the transaction, and those satisfying the
 * plan's {@link QuorumOverlap} and {@link CoordinatorOverlap} with the previous conflicting plan.
 *
 * Note that the coordinator processes its own requests locally (unobserved by the {@link ProtocolModel}), so we
 * always count it as having received them.
 */
class Quorums
{
    static class Quota
    {
        final Shard shard;
        final Set<Id> eligible;
        /** if non-empty, eligible replicas we prefer to deliver to before any others */
        final Set<Id> preferred;
        final int required;

        Quota(Shard shard, Set<Id> eligible, Set<Id> preferred, int required)
        {
            this.shard = shard;
            this.eligible = eligible;
            this.preferred = preferred;
            this.required = required;
        }

        boolean wants(Id to, Set<Id> delivered, Set<Id> pending)
        {
            if (!eligible.contains(to))
                return false;
            int count = count(delivered);
            if (count >= required)
                return false;
            if (preferred.isEmpty() || preferred.contains(to))
                return true;
            // only deliver to a replica we do not prefer if our preferred replicas cannot reach the quota
            int preferredPending = 0;
            for (Id id : preferred)
            {
                if (!delivered.contains(id) && pending.contains(id))
                    ++preferredPending;
            }
            return count + preferredPending < required;
        }

        int count(Set<Id> delivered)
        {
            int count = 0;
            for (Id id : eligible)
            {
                if (delivered.contains(id))
                    ++count;
            }
            return count;
        }

        @Override
        public String toString()
        {
            return shard.range + ":" + required + "/" + eligible;
        }
    }

    final ProtocolModel model;
    /** see {@link Scenario#lagging} */
    final Set<Id> lagging;
    final RandomSource random;

    Quorums(ProtocolModel model, Set<Id> lagging, RandomSource random)
    {
        this.model = model;
        this.lagging = lagging;
        this.random = random;
    }

    /**
     * @return true if the original coordinator's requests for {@code controlPhase} should be delivered to {@code to} now
     */
    boolean isWanted(Plan plan, Phase controlPhase, Id to)
    {
        Set<Id> delivered = delivered(plan, controlPhase);
        Set<Id> pending = pending(plan, controlPhase);
        for (Quota quota : quotas(plan, controlPhase))
        {
            if (quota.wants(to, delivered, pending))
                return true;
        }
        return false;
    }

    boolean isQuotaMet(Plan plan, Phase controlPhase)
    {
        Set<Id> delivered = delivered(plan, controlPhase);
        for (Quota quota : quotas(plan, controlPhase))
        {
            if (quota.count(delivered) < quota.required)
                return false;
        }
        return true;
    }

    /**
     * The replicas that have received the given phase's request from the original coordinator,
     * including the coordinator itself, which processes its own requests locally (unobserved by the model)
     */
    Set<Id> delivered(Plan plan, Phase controlPhase)
    {
        Set<Id> delivered = new LinkedHashSet<>();
        delivered.add(plan.txnId.node);
        for (PhaseState state : originalPhaseStates(plan, controlPhase))
            delivered.addAll(state.delivered);
        return delivered;
    }

    /**
     * The replicas the original coordinator has sent the given phase's requests to, that are still in flight
     */
    private Set<Id> pending(Plan plan, Phase controlPhase)
    {
        Set<Id> pending = new TreeSet<>();
        for (PhaseState state : originalPhaseStates(plan, controlPhase))
        {
            for (Id id : state.sent)
            {
                if (!state.delivered.contains(id) && !state.dropped.contains(id))
                    pending.add(id);
            }
        }
        return pending;
    }

    /**
     * @return true if the original coordinator has received a reply from every replica the given phase's requests
     *         have been delivered to
     */
    boolean hasAllReplies(Plan plan, Phase controlPhase)
    {
        for (PhaseState state : originalPhaseStates(plan, controlPhase))
        {
            if (state.awaitingReplies() > 0)
                return false;
        }
        return true;
    }

    boolean hasRepliesToSettle(Plan plan, Phase controlPhase)
    {
        if (!plan.holdsFinalPreAcceptReply() || controlPhase != Phase.PRE_ACCEPT)
            return hasAllReplies(plan, controlPhase);
        for (PhaseState state : originalPhaseStates(plan, controlPhase))
        {
            if (state.delivered.isEmpty())
                return false;
            if (state.awaitingReplies() > 1)
                return false;
        }
        return true;
    }

    /**
     * The state of each protocol phase at the original coordinator's ballot that belongs to {@code controlPhase}
     */
    private List<PhaseState> originalPhaseStates(Plan plan, Phase controlPhase)
    {
        List<PhaseState> states = new ArrayList<>(2);
        ProtocolModel.TxnState txn = model.get(plan.txnId);
        if (txn == null)
            return states;

        for (Phase phase : Phase.values())
        {
            if (Plan.controlPhaseOf(phase) != controlPhase)
                continue;
            PhaseState state = txn.get(Ballot.ZERO, phase);
            if (state != null)
                states.add(state);
        }
        return states;
    }

    private List<Quota> quotas(Plan plan, Phase controlPhase)
    {
        if (controlPhase == Phase.PRE_ACCEPT && plan.controlling != Phase.PRE_ACCEPT)
        {
            // when controlling Accept or Commit we also shape PreAccept to a slow quorum, leaving replicas untouched for Accept
            if (plan.preAcceptQuotas == null)
                plan.preAcceptQuotas = computeQuotas(plan, Phase.PRE_ACCEPT, Shape.MINIMAL);
            return plan.preAcceptQuotas;
        }
        if (controlPhase == Phase.ACCEPT && plan.controlling == Phase.COMMIT)
        {
            // when controlling Commit we also shape the preceding Accept round to a minimal quorum
            if (plan.acceptQuotas == null)
                plan.acceptQuotas = computeQuotas(plan, Phase.ACCEPT, Shape.MINIMAL);
            return plan.acceptQuotas;
        }
        if (plan.quotas == null)
            plan.quotas = computeQuotas(plan, plan.controlling, plan.shape);
        return plan.quotas;
    }

    private List<Quota> computeQuotas(Plan plan, Phase controlPhase, Shape shape)
    {
        List<Shard> shards = plan.shards;
        List<Quota> quotas = new ArrayList<>();
        int oneShy = shape == Shape.ONE_SHY ? random.nextInt(shards.size()) : -1;
        for (int i = 0 ; i < shards.size() ; ++i)
        {
            Shard shard = shards.get(i);
            Set<Id> eligible = new TreeSet<>();
            int required;
            if (controlPhase == Phase.PRE_ACCEPT && plan.controlling == Phase.PRE_ACCEPT && (plan.target != Target.SLOW || plan.holdsFinalPreAcceptReply()))
            {
                addElectorate(shard, eligible);
                required = (plan.target == Target.FAST || plan.holdsFinalPreAcceptReply()) ? shard.fastQuorumSize(plan.txnId) : shard.slowQuorumSize;
            }
            else if (controlPhase == Phase.ACCEPT && plan.target == Target.FAST)
            {
                // enable the fast quorum medium path: a fast quorum of the electorate (with the quorum sizes the Accept round uses)
                addElectorate(shard, eligible);
                required = shard.fastQuorumSize(Faults.privilegedFastQuorumMediumPath ? plan.txnId.fastPath() : FastPath.Unoptimised);
            }
            else
            {
                // a slow quorum; if we are denying the fast quorum medium path, the remaining Accept requests are
                // then failed so that the fast path is rejected (and we prefer replicas outside of the electorate)
                eligible.addAll(shard.nodes);
                required = shard.slowQuorumSize;
            }

            if (shape == Shape.SINGLE) required = singleQuota(plan, controlPhase, shard, eligible);
            else if (i == oneShy) --required;
            quotas.add(new Quota(shard, eligible, preferred(plan, controlPhase, shard, eligible), required));
        }
        return quotas;
    }

    private static void addElectorate(Shard shard, Set<Id> addTo)
    {
        for (Id id : shard.nodes)
        {
            if (shard.isInFastPath(id))
                addTo.add(id);
        }
    }

    /**
     * @return the quota for {@link Shape#SINGLE}
     */
    private static int singleQuota(Plan plan, Phase controlPhase, Shard shard, Set<Id> eligible)
    {
        if (controlPhase == Phase.PRE_ACCEPT)
        {
            // the minimum fast-path votes in a recovery quorum to suspect the fast path (which for odd rf with
            // full electorate equals maxFailures = rf - slowQuorumSize, the size of a disjoint minority)
            int maxRejects = shard.fastPathElectorateSize - shard.fastQuorumSize(plan.txnId);
            int electorateInRecovery = shard.recoveryQuorumSize - shard.notInFastPath.size();
            int suspect = Math.max(1, electorateInRecovery - Math.max(0, maxRejects));
            // for a privileged coordinator, the coordinator itself must be excluded from recovery, so its own
            // local PreAccept does not supply the vote in the recovery quorum
            if (plan.txnId.hasPrivilegedCoordinator() && eligible.contains(plan.txnId.node))
                suspect = Math.min(eligible.size(), suspect + 1);
            // when competing recoveries stop the first recovery at Accept, ensure a second remote replica has
            // PreAcceptedWithDeps so the first recovery coordinator's local Accept does not overwrite the only copy
            if (plan.recoverers > 1 && plan.raceTrigger == Plan.RaceTrigger.AFTER_FIRST_ACCEPT
                && plan.txnId.hasPrivilegedCoordinator() && eligible.contains(plan.txnId.node) && suspect < 3)
                suspect = Math.min(eligible.size(), 3);
            return Math.min(eligible.size(), suspect);
        }

        // the coordinator always counts as having received its own request, so if it is to be excluded from recovery
        // we need one further replica to have received the phase
        boolean coordinatorCountedAndExcluded = controlPhase != Phase.COMMIT
                                                && eligible.contains(plan.txnId.node)
                                                && plan.coordinatorRole.isExcluded();
        return coordinatorCountedAndExcluded ? 2 : 1;
    }

    /**
     * The replicas we prefer to include in the controlled phase's quorum: those with the least knowledge of the
     * transaction (and of its conflicts), i.e. lagging replicas, and replicas that did not take part in the previous
     * phase, so that each phase's quorum overlaps the knowledge of earlier phases as little as possible; together
     * with any joint quorum or coordinator overlap policy relative to the previous conflicting transaction.
     * When denying the fast quorum medium path, we also prefer replicas outside of the electorate.
     *
     * @return the preferred replicas, or the empty set if we prefer every eligible replica
     */
    private Set<Id> preferred(Plan plan, Phase controlPhase, Shard shard, Set<Id> eligible)
    {
        Set<Id> preferred = new TreeSet<>(eligible);

        // if the next conflicting plan wants a disjoint quorum, avoid its coordinator in our quorum
        Plan next = plan.nextConflicting;
        if (next != null && next.coordinatorNode != null && next.quorumOverlap == QuorumOverlap.DISJOINT && preferred.size() > 1)
            preferred.remove(next.coordinatorNode);

        // apply any joint relationship to the previous (or already-submitted next) conflicting plan
        Plan prev = plan.previousConflicting;
        if (prev != null && prev.txnId != null && prev.isMultiShardPreAcceptStop() && !shard.equals(prev.shards.get(0))
            && controlPhase == Phase.PRE_ACCEPT && plan.txnId != null && prev.txnId.compareTo(plan.txnId) < 0)
        {
            // include a non-home replica that received prev's PreAccept so this plan witnesses prev on the non-home shard
            Set<Id> prevDelivered = delivered(prev, Phase.PRE_ACCEPT);
            preferred = filterIfAny(preferred, prevDelivered::contains);
            return preferred.size() == eligible.size() ? Set.of() : preferred;
        }
        Plan other = plan.conflicting();
        if (other != null && plan.txnId != null && plan.txnId.compareTo(other.txnId) < 0)
        {
            Set<Id> otherReplicas = replicasOf(other, true);
            if (controlPhase == Phase.COMMIT && plan.stop && plan.shape != Shape.MINIMAL && plan.coordinatorRole.isExcluded())
            {
                // when stopping short of a Commit quorum and isolating the Commit recipient, prefer to isolate a replica
                // that witnessed the later conflicting transaction so the remaining replicas can recover without it
                preferred = filterIfAny(preferred, otherReplicas::contains);
                return preferred.size() == eligible.size() ? Set.of() : preferred;
            }
            if ((controlPhase == Phase.PRE_ACCEPT || controlPhase == Phase.ACCEPT) && plan.controlling == Phase.COMMIT)
            {
                // include the replica that witnessed the later conflicting transaction in PreAccept (so it has the
                // definition) and Accept (so CommitSlowPath succeeds on it and includes the later transaction in deps)
                preferred = filterIfAny(preferred, otherReplicas::contains);
                return preferred.size() == eligible.size() ? Set.of() : preferred;
            }
        }
        if (prev != null && prev.txnId != null)
        {
            if (plan.quorumOverlap != QuorumOverlap.ANY)
            {
                Set<Id> prevReplicas = replicasOf(prev, plan.quorumOverlap == QuorumOverlap.DISJOINT);
                boolean wantOverlap = plan.quorumOverlap == QuorumOverlap.OVERLAPPING;
                preferred = filterIfAny(preferred, id -> prevReplicas.contains(id) == wantOverlap);
            }

            if (plan.coordinatorOverlap == CoordinatorOverlap.EXCLUDE_PREV_COORDINATOR && preferred.size() > 1)
                preferred.remove(prev.txnId.node);
            else if (plan.coordinatorOverlap == CoordinatorOverlap.INCLUDE_PREV_COORDINATOR && !plan.quorumOverlap.avoidsCoordinator() && eligible.contains(prev.txnId.node))
                preferred.add(prev.txnId.node);
        }
        else if (next != null && next.txnId != null && next.quorumOverlap != QuorumOverlap.ANY)
        {
            Set<Id> nextReplicas = replicasOf(next, next.quorumOverlap == QuorumOverlap.DISJOINT);
            boolean wantOverlap = next.quorumOverlap == QuorumOverlap.OVERLAPPING;
            preferred = filterIfAny(preferred, id -> nextReplicas.contains(id) == wantOverlap);
        }

        // include any dissenting votes of this plan in its PreAccept/Accept quorum so they take effect on this plan
        // without needing to pollute replicas outside this plan's quorum
        if ((controlPhase == Phase.PRE_ACCEPT || controlPhase == Phase.ACCEPT) && !plan.votes.isEmpty()
            && !(controlPhase == Phase.PRE_ACCEPT && plan.controlling == Phase.PRE_ACCEPT && plan.target == Target.FAST))
        {
            for (Id voted : plan.votes.keySet())
            {
                if (eligible.contains(voted))
                    preferred.add(voted);
            }
        }

        Phase previous = controlPhase == Phase.ACCEPT ? Phase.PRE_ACCEPT : controlPhase == Phase.COMMIT ? Phase.ACCEPT : null;
        if (previous != null)
        {
            Set<Id> knew = new TreeSet<>();
            knew.add(plan.txnId.node);
            ProtocolModel.TxnState state = model.get(plan.txnId);
            PhaseState previousState = state == null ? null : state.get(Ballot.ZERO, previous);
            if (previousState == null && previous == Phase.ACCEPT && state != null)
                previousState = state.get(Ballot.ZERO, Phase.PRE_ACCEPT);
            if (previousState != null)
                knew.addAll(previousState.delivered);

            preferred = filterIfAny(preferred, id -> lagging.contains(id) || !knew.contains(id));
        }

        if (controlPhase == Phase.ACCEPT && plan.controlling == Phase.ACCEPT && plan.target != Target.FAST)
            preferred = filterIfAny(preferred, id -> !shard.isInFastPath(id));

        return preferred.size() == eligible.size() ? Set.of() : preferred;
    }

    /**
     * The replicas that took part in the previous plan: its coordinator and isolated replicas, and those that
     * received its latest phase (Accept and Commit, or else PreAccept); and if {@code includeVoters}, the replicas
     * whose votes it chose.
     */
    Set<Id> replicasOf(Plan prev, boolean includeVoters)
    {
        Set<Id> replicas = new TreeSet<>();
        replicas.add(prev.txnId.node);
        replicas.addAll(prev.isolated);
        if (includeVoters)
            replicas.addAll(prev.votes.keySet());
        ProtocolModel.TxnState prevState = model.get(prev.txnId);
        if (prevState != null)
        {
            PhaseState accept = prevState.get(Ballot.ZERO, Phase.ACCEPT);
            PhaseState commit = prevState.get(Ballot.ZERO, Phase.COMMIT);
            PhaseState preAccept = prevState.get(Ballot.ZERO, Phase.PRE_ACCEPT);
            if ((accept != null && !accept.delivered.isEmpty()) || (commit != null && !commit.delivered.isEmpty()))
            {
                if (accept != null) replicas.addAll(accept.delivered);
                if (commit != null) replicas.addAll(commit.delivered);
            }
            else if (preAccept != null)
            {
                replicas.addAll(preAccept.delivered);
            }
        }
        return replicas;
    }

    /**
     * @return the members of {@code ids} satisfying {@code test}, or {@code ids} if there are none
     */
    private static Set<Id> filterIfAny(Set<Id> ids, Predicate<Id> test)
    {
        Set<Id> filtered = new TreeSet<>();
        for (Id id : ids)
        {
            if (test.test(id))
                filtered.add(id);
        }
        return filtered.isEmpty() ? ids : filtered;
    }
}
