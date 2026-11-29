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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;

/**
 * A description of the cluster's protocol state at one moment (for diagnosis, never steering: see {@code PrefixContrast}),
 * taken at the first activation of a fault, so that the states in which a faulty branch does harm can be contrasted
 * with those in which it does not. Transactions are labelled by TxnId order ({@code TE} the earlier, {@code TL} the
 * later; {@code T} if alone), and nodes by role ({@code cE}, {@code cL}: the transactions' coordinators; {@code n}:
 * any other), so that runs compare alike. Features:
 *  - per transaction and node, its local state: status, {@code +p} if it has promised a recovery ballot, {@code +r} if
 *    it accepted (or committed) at one, its executeAt relative to its own TxnId and the other's ({@code =id}, {@code <o}
 *    or {@code >o}), and whether its known deps contain the other ({@code +dep}/{@code -dep}); counted over nodes
 *    ({@code x1}, {@code x2}, {@code x3+}, and {@code x1+});
 *  - the pair of both transactions' local states at each node, by its role, likewise counted;
 *  - per transaction, ballot (b0: the original coordinator's, r1, r2, ...: recovery ballots by order) and phase, what
 *    the network saw: replicas sent to, ok replies cast, fast votes cast ({@link ProtocolModel}).
 */
final class ActivationState
{
    private ActivationState() {}

    /** the plans with TxnIds, in TxnId order */
    static List<Plan> withIds(List<Plan> plans)
    {
        List<Plan> withIds = new ArrayList<>();
        for (Plan plan : plans)
            if (plan.txnId != null) withIds.add(plan);
        withIds.sort((a, b) -> a.txnId.compareTo(b.txnId));
        return withIds;
    }

    /** each transaction's label by TxnId order: {@code TE}, {@code TL} (and {@code T<i>} between), or {@code T} if alone */
    static Map<TxnId, String> labels(List<Plan> plans)
    {
        List<Plan> withIds = withIds(plans);
        Map<TxnId, String> label = new HashMap<>();
        for (int i = 0 ; i < withIds.size() ; ++i)
            label.put(withIds.get(i).txnId, withIds.size() == 1 ? "T" : i == 0 ? "TE" : i == withIds.size() - 1 ? "TL" : "T" + i);
        return label;
    }

    /** the margins of the decisions taken so far (see {@link DecisionMargins#features}), labelled as here */
    static Set<String> margins(DecisionMargins margins, ProtocolModel model, List<Plan> plans)
    {
        return margins.features(labels(plans)::get, model);
    }

    static Set<String> snapshot(Iterable<Node> nodes, ProtocolModel model, List<Plan> plans, @Nullable DecisionMargins margins)
    {
        List<Plan> withIds = withIds(plans);
        Map<TxnId, String> label = labels(plans);
        Map<Id, String> role = new HashMap<>();
        for (Plan plan : withIds)
        {
            String l = label.get(plan.txnId);
            if (plan.coordinatorNode != null)
                role.merge(plan.coordinatorNode, "c" + l.substring(1), (a, b) -> a + b);
        }

        Set<String> features = new TreeSet<>();
        // local state per node, per transaction
        Map<String, Integer> counts = new TreeMap<>();
        for (Node node : nodes)
        {
            String nodeRole = role.getOrDefault(node.id(), "n");
            List<String> states = new ArrayList<>();
            for (Plan plan : withIds)
            {
                String l = label.get(plan.txnId);
                String state = state(node, plan.txnId, withIds);
                states.add(l + "=" + state);
                counts.merge(l + "=" + state, 1, Integer::sum);
                if (!nodeRole.equals("n"))
                    features.add("@" + nodeRole + " " + l + "=" + state);
            }
            if (states.size() > 1)
                counts.merge("@" + nodeRole + " " + String.join("|", states), 1, Integer::sum);
        }
        counts.forEach((f, n) -> {
            features.add(f + " x" + (n >= 3 ? "3+" : n));
            features.add(f + " x1+");
        });

        // what the network saw, per transaction, ballot and phase
        for (Plan plan : withIds)
        {
            ProtocolModel.TxnState txn = model.get(plan.txnId);
            if (txn == null) continue;
            String l = label.get(plan.txnId);
            int r = 0;
            for (Ballot ballot : txn.ballots())
            {
                String b = ballot.equals(Ballot.ZERO) ? "b0" : "r" + (++r);
                for (Phase phase : Phase.values())
                {
                    PhaseState state = txn.get(ballot, phase);
                    if (state == null || state.sent.isEmpty()) continue;
                    String p = l + "." + b + ":" + phase;
                    features.add(p + " sent");
                    features.add(p + " ok=" + bucket(state.sentOk.size()));
                    if (phase == Phase.PRE_ACCEPT) features.add(p + " fast=" + bucket(state.sentFastVotes.size()));
                    if (!state.failed.isEmpty()) features.add(p + " failed");
                    if (!state.dropped.isEmpty()) features.add(p + " dropped");
                }
            }
        }
        // the margins of the decisions taken so far (see DecisionMargins)
        if (margins != null)
            features.addAll(margins.features(label::get, model));
        return features;
    }

    private static String bucket(int n)
    {
        return n >= 4 ? "4+" : Integer.toString(n);
    }

    /** the local state of the transaction at the node (its first command store's that knows it) */
    private static String state(Node node, TxnId txnId, List<Plan> plans)
    {
        Command command = null;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            command = LocalCommands.get(store, txnId);
            if (command != null) break;
        }
        if (command == null)
            return "none";
        StringBuilder sb = new StringBuilder(command.saveStatus().status.name());
        if (command.promised().compareTo(Ballot.ZERO) > 0) sb.append("+p");
        if (command.acceptedOrCommitted().compareTo(Ballot.ZERO) > 0) sb.append("+r");
        Timestamp executeAt = command.executeAtIfKnown();
        for (Plan other : plans)
        {
            if (other.txnId.equals(txnId)) continue;
            if (executeAt != null)
            {
                if (executeAt.equals(txnId)) sb.append("=id");
                sb.append(executeAt.compareTo(other.txnId) < 0 ? "<o" : ">o");
            }
            if (command.partialDeps() != null)
                sb.append(command.partialDeps().contains(other.txnId) ? "+dep" : "-dep");
            break;
        }
        return sb.toString();
    }
}
