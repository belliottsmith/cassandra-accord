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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.LongFunction;
import javax.annotation.Nullable;

import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.primitives.Participants;
import accord.primitives.Routable;
import accord.primitives.SaveStatus;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;
import accord.topology.Topology;

/**
 * Validates that no transaction is decided inconsistently with a value that may already have been chosen, as
 * determined from the votes replicas have <em>cast</em> (whether or not they were delivered to the coordinator):
 *  - if a fast quorum of the electorate of every shard voted for txnId in the original coordinator's PreAccept round,
 *    and the coordinator had not proposed a different executeAt at ballot zero, then the coordinator may have taken
 *    the fast path, so the transaction must execute at txnId;
 *  - if a slow quorum of every shard accepted a proposal at some ballot, then the proposal is chosen, so the
 *    transaction must execute at the proposed executeAt (or be invalidated, for an invalidation proposal).
 *
 * This detects unsafe decisions even if the coordinator was stopped before it could act on what was chosen (i.e.
 * before the inconsistency becomes visible to clients or to replicas).
 *
 * Messages a node sends to itself are processed locally and are not observed by the network, so we inspect the
 * local state of each coordinator once it has sent a round's requests, to determine its own vote.
 */
public class ChosenValues implements DirectedNetwork.Listener, Oracle
{
    public static class Violation extends AssertionError
    {
        public Violation(String message)
        {
            super(message);
        }
    }


    /**
     * A coordinator's own vote in a voting round, which it casts locally (unobserved by the network)
     */
    static class LocalVote
    {
        final Id node;
        final PhaseState state;
        int attempts;
        /** once determined: whether the vote was ok (e.g. accepted the proposal), and for PreAccept whether it was a fast path vote */
        boolean ok, fast;

        LocalVote(Id node, PhaseState state)
        {
            this.node = node;
            this.state = state;
        }

        /**
         * @return true if we could determine the vote (setting {@link #ok} and {@link #fast}), false if not (yet) determinable
         */
        boolean determine(Node node)
        {
            boolean any = false, ok = true, fast = true;
            for (DelayedCommandStore store : LocalCommands.stores(node))
            {
                Command command = LocalCommands.get(store, state.txnId);
                if (command == null)
                    continue;

                // a NotAccept proposes invalidation for its scope (a single key), so only the stores owning it vote
                if (state.phase == Phase.NOT_ACCEPT && state.scope != null
                    && !store.unsafeGetRangesForEpoch().allAt(state.txnId.epoch()).intersects(state.scope))
                    continue;

                SaveStatus saveStatus = command.saveStatus();
                switch (state.phase)
                {
                    default: throw new AssertionError();
                    case PRE_ACCEPT:
                    {
                        if (saveStatus.status != Status.PreAccepted)
                            return false;
                        // a privileged coordinator records its vote (e.g. SaveStatus.PreAcceptedWithVote), so for it
                        // SaveStatus.PreAccepted has no vote recorded; any other coordinator's vote is its PreAccepted
                        // executeAt, unless it had promised a recovery ballot (which rejects its own PreAccept)
                        boolean privileged = state.txnId.hasPrivilegedCoordinator();
                        if (privileged && saveStatus == SaveStatus.PreAccepted)
                            return false;
                        any = true;
                        Timestamp executeAt = command.executeAt();
                        fast &= executeAt != null && executeAt.equals(state.txnId) && (privileged || command.promised().equals(Ballot.ZERO));
                        break;
                    }
                    case ACCEPT:
                    {
                        if (!command.acceptedOrCommitted().equals(state.ballot) || command.status() == Status.AcceptedInvalidate || command.status().compareTo(Status.AcceptedMedium) < 0)
                            return false;
                        any = true;
                        ok &= Objects.equals(command.executeAt(), state.executeAt);
                        break;
                    }
                    case NOT_ACCEPT:
                    {
                        if (!command.acceptedOrCommitted().equals(state.ballot) || command.status() != Status.AcceptedInvalidate)
                            return false;
                        any = true;
                    }
                }
            }
            if (!any)
                return false;
            this.ok = ok;
            this.fast = fast && state.phase == Phase.PRE_ACCEPT;
            return true;
        }
    }

    final ProtocolModel model;
    final Map<Id, Node> nodes;
    final OracleStats stats;
    /** coordinators whose own (local) vote we have yet to observe */
    final List<LocalVote> pending = new ArrayList<>();
    /** the local votes of coordinators, by phase state */
    final Map<PhaseState, Boolean> localOk = new HashMap<>(), localFast = new HashMap<>();
    /** phase states found to be chosen, so we count them only once */
    final Set<PhaseState> chosen = new HashSet<>();

    /** the topology of each epoch */
    final LongFunction<Topology> topologies;

    public ChosenValues(ProtocolModel model, Map<Id, Node> nodes, LongFunction<Topology> topologies, OracleStats stats)
    {
        this.model = model;
        this.nodes = nodes;
        this.topologies = topologies;
        this.stats = stats;
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        if (message.isReply() || message.isFromClient())
            return;

        PhaseState state = model.stateOf(message);
        if (state == null || !isVotingPhase(state) || localOk.containsKey(state))
            return;

        for (LocalVote vote : pending)
        {
            if (vote.state == state)
                return;
        }
        pending.add(new LocalVote(message.src(), state));
    }

    private static boolean isVotingPhase(PhaseState state)
    {
        switch (state.phase)
        {
            case PRE_ACCEPT: return state.ballot.equals(Ballot.ZERO);
            case ACCEPT: case NOT_ACCEPT: return true;
            default: return false;
        }
    }

    @Override
    public void beforeDecision()
    {
        observe();
    }

    /**
     * Observe the local vote of any coordinator that has sent a voting round since we last looked
     * (local requests are processed before the simulation's next decision)
     */
    void observe()
    {
        Iterator<LocalVote> iter = pending.iterator();
        while (iter.hasNext())
        {
            LocalVote vote = iter.next();
            if (!vote.determine(nodes.get(vote.node)) && ++vote.attempts < 3)
                continue;

            iter.remove();
            localOk.put(vote.state, vote.ok);
            localFast.put(vote.state, vote.fast);
        }
    }

    /**
     * Check the decisions known to replicas against any values we find to have been chosen
     */
    @Override
    public void check()
    {
        observe();
        Map<TxnId, Timestamp> executes = new HashMap<>();
        Map<TxnId, String> executesAt = new HashMap<>();
        Set<TxnId> invalidated = new TreeSet<>();
        LocalCommands.forEach(nodes.values(), (node, store, txnId, command) -> {
            // we analyse the fast and slow paths of key transactions (not e.g. the sync points of bootstrapping)
            if (!txnId.is(Routable.Domain.Key)) return;
            if (command.known().isInvalidated()) invalidated.add(txnId);
            else if (command.known().isExecuteAtKnown())
            {
                executes.putIfAbsent(txnId, command.executeAt());
                executesAt.putIfAbsent(txnId, node.id() + ":" + store.id() + "=" + command.saveStatus());
            }
        });

        for (ProtocolModel.TxnState txn : model.txns.values())
        {
            TxnId txnId = txn.txnId;
            Timestamp executeAt = executes.get(txnId);
            boolean isInvalidated = invalidated.contains(txnId);
            if (executeAt == null && !isInvalidated)
                continue;

            String decided = isInvalidated ? "invalidated" : "decided to execute at " + executeAt + " (" + executesAt.get(txnId) + ")";
            List<Shard> shards = shards(txnId);
            if (shards.isEmpty())
                continue;

            for (Ballot ballot : txn.ballots())
            {
                for (Phase phase : new Phase[] { Phase.PRE_ACCEPT, Phase.ACCEPT, Phase.NOT_ACCEPT })
                {
                    PhaseState state = txn.get(ballot, phase);
                    if (state == null || !isVotingPhase(state))
                        continue;

                    switch (phase)
                    {
                        case PRE_ACCEPT:
                            if (!mayHaveTakenFastPath(txn, state, shards))
                                continue;
                            if (chosen.add(state)) ++stats.fastChosen;
                            if (isInvalidated || !executeAt.equals(txnId))
                                throw new Violation(txnId + " may have been decided on the fast path (fast votes " + votes(state, true) + "), but is " + decided + "; " + txn);
                            break;

                        case ACCEPT:
                            if (!hasAcceptQuorum(state))
                                continue;
                            if (chosen.add(state)) ++stats.acceptChosen;
                            if (isInvalidated || !executeAt.equals(state.executeAt))
                                throw new Violation(txnId + " was accepted at " + ballot + " with executeAt " + state.executeAt + " by a quorum (" + votes(state, false) + "), but is " + decided + "; " + txn);
                            break;

                        case NOT_ACCEPT:
                            // chosen by a quorum of the shards of the key it is proposed for
                            List<Shard> notAcceptShards = shardsOf(state.scope, txnId.epoch(), shards);
                            if (notAcceptShards.isEmpty() || !hasQuorum(state, notAcceptShards, false))
                                continue;
                            if (chosen.add(state)) ++stats.invalidateChosen;
                            if (!isInvalidated)
                                throw new Violation(txnId + " was accepted for invalidation at " + ballot + " by a quorum (" + votes(state, false) + "), but is " + decided + "; " + txn);
                            break;
                    }
                }
            }
        }
    }

    /**
     * @return the executeAts the transaction may already have been chosen to execute at, as the votes cast imply: its
     *         TxnId if its original coordinator may have taken the fast path, and the executeAt of each Accept round
     *         a quorum accepted (see the class comment); empty if none
     */
    public List<Timestamp> possiblyChosen(TxnId txnId)
    {
        observe();
        List<Timestamp> result = new ArrayList<>();
        ProtocolModel.TxnState txn = model.get(txnId);
        if (txn == null)
            return result;
        if (mayHaveTakenFastPath(txnId))
            result.add(txnId);
        for (Ballot ballot : txn.ballots())
        {
            PhaseState accept = txn.get(ballot, Phase.ACCEPT);
            if (accept != null && accept.executeAt != null && hasAcceptQuorum(accept))
                result.add(accept.executeAt);
        }
        return result;
    }

    /**
     * @return true if the transaction may have been decided on the fast path by its original coordinator
     */
    public boolean mayHaveTakenFastPath(TxnId txnId)
    {
        ProtocolModel.TxnState txn = model.get(txnId);
        PhaseState preAccept = txn == null ? null : txn.get(Ballot.ZERO, Phase.PRE_ACCEPT);
        List<Shard> shards = shards(txnId);
        return preAccept != null && !shards.isEmpty() && mayHaveTakenFastPath(txn, preAccept, shards);
    }

    private boolean mayHaveTakenFastPath(ProtocolModel.TxnState txn, PhaseState preAccept, List<Shard> shards)
    {
        TxnId txnId = txn.txnId;
        if (!txnId.hasFastPath())
            return false;

        // if the coordinator proposed a different executeAt at ballot zero, it did not take the fast path
        PhaseState accept = txn.get(Ballot.ZERO, Phase.ACCEPT);
        if (accept != null && accept.executeAt != null && !accept.executeAt.equals(txnId))
            return false;
        if (txn.get(Ballot.ZERO, Phase.NOT_ACCEPT) != null)
            return false;

        if (txnId.hasPrivilegedCoordinator())
        {
            // the privileged coordinator fast quorums are only valid with the coordinator's own vote
            if (!Boolean.TRUE.equals(localFast.get(preAccept)))
                return false;

            // only the coordinator may decide the privileged fast path, so if the coordinator has itself taken part in
            // a recovery (without having decided the fast path) then the fast path was not taken; recovery may know this
            if (null != LocalCommands.find(nodes.get(txnId.node), txnId, command -> !command.promised().equals(Ballot.ZERO)))
                return false;
        }

        return hasQuorum(preAccept, shards, true);
    }

    /**
     * @return true if an Accept round has a quorum in every epoch from its TxnId's to its executeAt's (as the
     *         coordinator requires; see {@link EpochChanges})
     */
    private boolean hasAcceptQuorum(PhaseState state)
    {
        TxnId txnId = state.txnId;
        long maxEpoch = state.executeAt == null ? txnId.epoch() : Math.max(txnId.epoch(), state.executeAt.epoch());
        for (long epoch = txnId.epoch() ; epoch <= maxEpoch ; ++epoch)
        {
            List<Shard> shards = shards(txnId, epoch);
            if (shards.isEmpty() || !hasQuorum(state, shards, false))
                return false;
        }
        return true;
    }

    private boolean hasQuorum(PhaseState state, List<Shard> shards, boolean fast)
    {
        Set<Id> votes = votes(state, fast);
        for (Shard shard : shards)
        {
            int count = 0;
            for (Id id : shard.nodes)
            {
                if (votes.contains(id) && (!fast || shard.isInFastPath(id)))
                    ++count;
            }
            if (count < (fast ? shard.fastQuorumSize(state.txnId) : shard.slowQuorumSize))
                return false;
        }
        return true;
    }

    private Set<Id> votes(PhaseState state, boolean fast)
    {
        Set<Id> votes = new TreeSet<>(fast ? state.sentFastVotes : state.sentOk);
        Id coordinator = state.coordinator();
        if (Boolean.TRUE.equals((fast ? localFast : localOk).get(state)))
            votes.add(coordinator);
        return votes;
    }

    /**
     * @return the shards of the transaction in its TxnId's epoch (in which its fast path, if any, is decided)
     */
    private List<Shard> shards(TxnId txnId)
    {
        return shards(txnId, txnId.epoch());
    }

    /**
     * @return the shards of the transaction in the given epoch: those of its full route, as sent by its coordinator (in
     *         PreAccept or BeginRecovery), or else the union of the routes replicas know of it. A single replica's route
     *         may be partial (covering only the shards it replicates), and a partial view of the shards would admit
     *         fast or slow quorums that do not exist in every shard.
     */
    private List<Shard> shards(TxnId txnId, long epoch)
    {
        Topology topology = topologies.apply(epoch);
        List<Shard> shards = new ArrayList<>();
        ProtocolModel.TxnState txn = model.get(txnId);
        if (txn != null && txn.route != null)
        {
            addShards(topology, txn.route, shards);
            return shards;
        }

        LocalCommands.forEach(nodes.values(), txnId, (node, store, ignore, command) -> {
            if (command.participants() != null && command.participants().route() != null)
                addShards(topology, command.participants().route(), shards);
        });
        return shards;
    }

    private static void addShards(Topology topology, Unseekables<?> participants, List<Shard> into)
    {
        for (Shard shard : topology.shards())
        {
            if (participants.intersects(shard.range) && !into.contains(shard))
                into.add(shard);
        }
    }

    /**
     * @return the shards of the given epoch intersecting {@code scope}, or {@code otherwise} if it is unknown
     */
    private List<Shard> shardsOf(@Nullable Participants<?> scope, long epoch, List<Shard> otherwise)
    {
        if (scope == null)
            return otherwise;
        List<Shard> shards = new ArrayList<>();
        addShards(topologies.apply(epoch), scope, shards);
        return shards;
    }
}
