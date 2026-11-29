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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Reply;
import accord.primitives.Ballot;
import accord.primitives.Status;
import accord.primitives.TxnId;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;

/**
 * Features of the interleaving of a run at its nodes, for guided search (plans/archive/REFACTOR_PLAN.md, stage 4): the level at
 * which Accord's correctness arguments work (what a replica knew of each transaction when another's round reached
 * it; what a coordinator knew when it heard a reply; what a node knew when it began a recovery, crashed or was
 * isolated), observed from the network, replicas' state and events the director reports, never from a director's
 * genes, so that they mean the same for every director.
 *
 * An observation at a node is of a protocol round (with a {@link Phase} other than {@link Phase#OTHER}), named by its
 * transaction's label, its flow and its phase, e.g. {@code T0.c:ACCEPT} (the original coordinator's Accept) or
 * {@code T1.r1:BEGIN_RECOVERY} (the first recovery or invalidation ballot's), or of a local event:
 *  - a round's request reaching the node (as a replica): {@code T0.c:ACCEPT};
 *  - a reply to, or a failure of, the node's own round's request: {@code T0.c:ACCEPT/rep}, {@code T0.c:ACCEPT/fail};
 *  - a flow beginning at the node ({@code T0.r1:start}, at its first protocol round) and, as the director reports
 *    them (see {@link accord.test.impl.directed.schedule.ScheduleDirector#localEvents}), a flow crashing
 *    ({@code T0.c:CRASH}) or the node being isolated or healed ({@code ISOLATED}, {@code HEALED}).
 * The features: for each observation, the status of each transaction at the node at that moment, and whether the
 * node had promised a ballot, with the number of nodes at which this held ({@code 1}, {@code 2}, {@code 3+}); e.g.
 * {@code T1.c:PRE_ACCEPT at T0=PreAccepted x2} (two replicas had T0's PreAccept before T1's),
 * {@code T0.c:PRE_ACCEPT/rep at T0=PreAccepted+p x1} (the coordinator heard a vote after promising a recovery),
 * {@code T0.c:COMMIT at T0=PreAccepted+p} (a stale Commit reaching a replica that promised a recovery),
 * {@code T0.r1:start at T1=Accepted} (a recovery begun where another transaction was accepted).
 *
 * (A first version also reported, for every two observations of different flows at a node, which came first. The
 * ordering depth analysis suggested it, but it produced ~20x as many distinct features as the rest of the run, so
 * that guided search admitted ~17% of runs to its corpus and found less; plans/archive/REFACTOR_PLAN.md, stage 4.)
 *
 * All are temporal features (prefixed {@code '<'}), so are not combined into conjunctions (see {@link FeatureCounts}).
 */
class ArrivalFeatures implements DirectedNetwork.Listener
{
    private final ProtocolModel model;
    private final Map<Id, Node> nodes;
    private final Function<TxnId, String> labelOf;
    /** the TxnIds of the run's transactions issued so far */
    private final Supplier<List<TxnId>> txnIds;
    private final LongSupplier calls;

    /** for each state feature (without its count), the nodes at which it held, and when it was first observed */
    private final Map<String, Set<Id>> nodesOf = new LinkedHashMap<>();
    private final Map<String, Long> firstAt = new HashMap<>();
    /** the rounds whose request has reached each node */
    private final Map<Id, Set<String>> received = new HashMap<>();
    /** the flows that have begun (at their first protocol round) */
    private final Set<String> started = new HashSet<>();

    ArrivalFeatures(ProtocolModel model, Map<Id, Node> nodes, Function<TxnId, String> labelOf,
                    Supplier<List<TxnId>> txnIds, LongSupplier calls)
    {
        this.model = model;
        this.nodes = nodes;
        this.labelOf = labelOf;
        this.txnIds = txnIds;
        this.calls = calls;
    }

    /** a request's protocol round, as {@code (flow, round)}, or null if it is not one of a plan's transactions' */
    private String[] roundOf(DirectedNetwork.InFlight message, Id requester)
    {
        PhaseState state = model.stateOf(message);
        // (protocol rounds only: polls such as CheckStatus and Await, of recoveries' first passes and Waiting fetches,
        // would add many features of little meaning)
        if (state == null || state.phase == Phase.OTHER)
            return null;
        String txn = labelOf.apply(state.txnId);
        if (txn == null)
            return null;
        String flow = txn + '.' + flowOf(state, requester);
        return new String[] { flow, flow + ':' + state.phase.name() };
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        if (message.isReply() || message.isFromClient())
            return;
        String[] round = roundOf(message, message.src());
        if (round == null || !started.add(round[0]))
            return;
        observe(message.src(), round[0] + ":start");
    }

    @Override
    public void onDeliver(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient())
            return;
        if (message.isReply())
        {
            // a reply to the request of a round, reaching the round's coordinator
            String[] round = roundOf(message, message.dst());
            if (round != null)
                observe(message.dst(), round[1] + (message.message() instanceof Reply.FailureReply ? "/fail" : "/rep"));
            return;
        }
        String[] round = roundOf(message, message.src());
        if (round != null && received.computeIfAbsent(message.dst(), ignore -> new HashSet<>()).add(round[1]))
            observe(message.dst(), round[1]);
    }

    @Override
    public void onFail(DirectedNetwork.InFlight message)
    {
        if (message.isReply() || message.isFromClient())
            return;
        String[] round = roundOf(message, message.src());
        if (round != null)
            observe(message.src(), round[1] + "/fail");
    }

    /**
     * An event at a node that no message reports (e.g. a flow crashing, the node being isolated), named
     * {@code <flow>:<EVENT>} for an event of a flow, else {@code <EVENT>}
     */
    void onLocalEvent(Id node, String event)
    {
        observe(node, event);
    }

    private void observe(Id node, String name)
    {
        Node n = nodes.get(node);
        if (n == null)
            return;
        long at = calls.getAsLong();
        for (TxnId txnId : txnIds.get())
        {
            if (txnId == null) continue;
            String other = labelOf.apply(txnId);
            if (other == null) continue;
            String feature = name + " at " + other + '=' + localState(n, txnId);
            nodesOf.computeIfAbsent(feature, ignore -> new HashSet<>()).add(node);
            firstAt.putIfAbsent(feature, at);
        }
    }

    /**
     * the flow of a request: the original coordinator's ({@code c}), the k-th recovery or invalidation ballot's
     * ({@code r<k>}), or another node's at ballot zero ({@code x})
     */
    private String flowOf(PhaseState state, Id requester)
    {
        if (state.ballot.equals(Ballot.ZERO))
            return requester.equals(state.txnId.node) ? "c" : "x";
        ProtocolModel.TxnState txn = model.get(state.txnId);
        int rank = 1;
        if (txn != null)
        {
            for (Ballot ballot : txn.ballots())
            {
                if (ballot.equals(Ballot.ZERO)) continue;
                if (ballot.compareTo(state.ballot) >= 0) break;
                ++rank;
            }
        }
        return "r" + rank;
    }

    /** the highest status of the transaction in any of the node's stores, and whether any has promised a ballot */
    private static String localState(Node node, TxnId txnId)
    {
        Status status = null;
        boolean promised = false;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Command command = LocalCommands.get(store, txnId);
            if (command == null) continue;
            if (status == null || command.status().compareTo(status) > 0) status = command.status();
            promised |= !command.promised().equals(Ballot.ZERO);
        }
        return status == null ? "none" : status.name() + (promised ? "+p" : "");
    }

    /**
     * Add the features of the run to {@code into}
     * @param end the decision at which the run ended (when the counts are known)
     */
    void addTo(Map<String, Long> into, long end)
    {
        nodesOf.forEach((feature, at) -> {
            int count = at.size();
            into.putIfAbsent("<@ " + feature + " x" + (count >= 3 ? "3+" : Integer.toString(count)), firstAt.get(feature));
        });
    }
}
