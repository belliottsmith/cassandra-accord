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
import java.util.List;

import org.agrona.collections.LongArrayList;

import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;

/**
 * The cells of a run, for {@link GoExplore}: a coarse abstraction of the cluster's protocol state (never of fault
 * activations), recorded at each call to the director whenever it changes. At the finest {@link #RESOLUTION}, a cell
 * is a hash of:
 *  - each transaction's local state at each node, as a class (none; NotDefined, promised or not; PreAccepted with a
 *    fast or slow vote; Accepted; AcceptedInvalidate; Committed; Stable; Applied; Invalidated; Truncated), with
 *    whether the node promised a recovery ballot and whether its deps contain the other transaction; counted per
 *    class (capped at 3), so that which replicas are in each class does not matter;
 *  - the pair of both transactions' classes at each transaction's coordinator;
 *  - per transaction, the recovery ballots begun (capped at 2), the phases each ballot has sent, and the fast votes
 *    cast in the original coordinator's PreAccept (capped at 4);
 *  - the configuration's roles: per transaction, whether it is privileged and whether its shards' electorates are full.
 * Transactions are ordered by TxnId once issued (by plan order until then), so that runs with the roles exchanged
 * share cells.
 */
final class Cells
{
    final Iterable<Node> nodes;
    final ProtocolModel model;
    final List<Plan> plans;
    /** the calls at which the cell changed, and the cell from then */
    final LongArrayList calls = new LongArrayList(), cells = new LongArrayList();
    private long last;

    Cells(Iterable<Node> nodes, ProtocolModel model, List<Plan> plans)
    {
        this.nodes = nodes;
        this.model = model;
        this.plans = plans;
    }

    /**
     * at resolution 4 and above, the protocol decision points (branch events, see {@link RunFeatures}) taken so far,
     * by the transaction's TxnId order (as each transaction's index among those issued so far, at the time), less any
     * unrewarded (see {@link #UNREWARDED}); hashed into the cell, so that cells also distinguish which of the
     * protocol's decisions a run has reached
     */
    private long branches;
    /** branch events that do not distinguish cells (e.g. the {@code UNSEEN} faults' sites, see {@link FeatureCounts#UNSEEN_SITES}) */
    static java.util.Set<String> UNREWARDED = java.util.Set.of();

    void onBranch(accord.api.BranchEventListener.Branch branch, TxnId txnId)
    {
        if (RESOLUTION < 4 || UNREWARDED.contains(branch.name()))
            return;
        int index = 0;
        if (txnId != null)
            for (Plan plan : plans)
                if (plan.txnId != null && plan.txnId.compareTo(txnId) < 0) ++index;
        branches |= 1L << ((branch.ordinal() * 2 + Math.min(index, 1)) & 63);
    }

    void record(long call)
    {
        long cell = cell();
        if (!cells.isEmpty() && cell == last)
            return;
        last = cell;
        calls.addLong(call);
        cells.addLong(cell);
    }

    private static long mix(long h, long v)
    {
        return (h ^ v) * 0x100000001b3L;
    }

    /**
     * the resolution of cells: 0 (fine: every class with its flags counted to 3, the phases of each ballot and the fast
     * votes cast), 1 (medium: base classes counted to 2, with counts of promised and dependent nodes), 2 (coarse: each
     * transaction's furthest class and how many reached it), 3 (coarsest: each transaction's furthest class, how many
     * nodes know it, whether any promised a recovery ballot, and its recovery ballots, without the coordinators' pairs);
     * see {@code -Daccord.directed.cells}
     */
    static int RESOLUTION = Integer.getInteger("accord.directed.cells", 1);

    private Node[] nodeArray;
    private int[] coordinatorIndex;
    private final List<Plan> ordered = new ArrayList<>();
    private final int[] counts = new int[CLASSES * 4];
    private int[] classes;

    long cell()
    {
        if (nodeArray == null)
        {
            List<Node> list = new ArrayList<>();
            for (Node node : nodes) list.add(node);
            nodeArray = list.toArray(new Node[0]);
            classes = new int[nodeArray.length];
        }
        ordered.clear();
        ordered.addAll(plans);
        if (ordered.size() > 1)
            ordered.sort((a, b) -> a.txnId == null || b.txnId == null ? Boolean.compare(a.txnId == null, b.txnId == null) : a.txnId.compareTo(b.txnId));
        long h = mix(0xcbf29ce484222325L, branches);
        for (Plan plan : ordered)
        {
            if (plan.txnId == null) { h = mix(h, 0xdead); continue; }
            TxnId other = null;
            for (Plan p : ordered) if (p != plan && p.txnId != null) { other = p.txnId; break; }
            java.util.Arrays.fill(counts, 0);
            for (int n = 0 ; n < nodeArray.length ; ++n)
                ++counts[classes[n] = classOf(nodeArray[n], plan.txnId, other)];
            switch (RESOLUTION)
            {
                case 0:
                    for (int i = 0 ; i < counts.length ; ++i)
                        if (counts[i] > 0) h = mix(h, (long) i << 8 | Math.min(3, counts[i]));
                    break;
                case 1:
                {
                    int promised = 0, dep = 0;
                    int[] base = new int[CLASSES];
                    for (int i = 0 ; i < counts.length ; ++i)
                    {
                        base[i % CLASSES] += counts[i];
                        if (((i / CLASSES) & 1) != 0) promised += counts[i];
                        if (((i / CLASSES) & 2) != 0) dep += counts[i];
                    }
                    for (int i = 1 ; i < CLASSES ; ++i)
                        if (base[i] > 0) h = mix(h, (long) i << 8 | Math.min(2, base[i]));
                    h = mix(h, 0x200 | Math.min(2, promised) << 2 | Math.min(1, dep));
                    break;
                }
                case 3: case 4:
                {
                    int furthest = 0, known = 0;
                    boolean promised = false;
                    for (int i = 0 ; i < counts.length ; ++i)
                    {
                        if (counts[i] == 0) continue;
                        int c = i % CLASSES;
                        furthest = Math.max(furthest, c);
                        if (c != 0) known += counts[i];
                        promised |= ((i / CLASSES) & 1) != 0;
                    }
                    h = mix(h, (long) furthest << 8 | Math.min(3, known) << 2 | (promised ? 1 : 0));
                    break;
                }
                default:
                {
                    int furthest = 0, at = 0;
                    boolean promised = false, dep = false;
                    for (int i = 0 ; i < counts.length ; ++i)
                    {
                        if (counts[i] == 0) continue;
                        int c = i % CLASSES;
                        if (c > furthest) { furthest = c; at = 0; }
                        if (c == furthest) at += counts[i];
                        promised |= ((i / CLASSES) & 1) != 0;
                        dep |= ((i / CLASSES) & 2) != 0;
                    }
                    h = mix(h, (long) furthest << 8 | Math.min(2, at) << 2 | (promised ? 2 : 0) | (dep ? 1 : 0));
                }
            }

            // the pair of classes at each coordinator
            for (Plan coordinatorOf : RESOLUTION == 3 ? java.util.Collections.<Plan>emptyList() : ordered)
            {
                int c = 0xff;
                for (int n = 0 ; n < nodeArray.length ; ++n) if (nodeArray[n].id().equals(coordinatorOf.coordinatorNode)) c = classes[n];
                h = mix(h, RESOLUTION == 0 || c == 0xff ? c : c % CLASSES);
            }

            // what the network saw
            ProtocolModel.TxnState txn = model.get(plan.txnId);
            if (txn != null)
            {
                if (RESOLUTION == 0)
                {
                    int ballots = 0;
                    for (Ballot ballot : txn.ballots())
                    {
                        if (ballots > 2) break;
                        long phases = 0;
                        for (Phase phase : Phase.values())
                        {
                            PhaseState state = txn.get(ballot, phase);
                            if (state != null && !state.sent.isEmpty() && phase != Phase.OTHER) phases |= 1L << phase.ordinal();
                        }
                        h = mix(h, (long) ballots << 16 | phases);
                        if (ballot.equals(Ballot.ZERO))
                        {
                            PhaseState preAccept = txn.get(ballot, Phase.PRE_ACCEPT);
                            if (preAccept != null) h = mix(h, 0x100 | Math.min(4, preAccept.sentFastVotes.size()));
                        }
                        ++ballots;
                    }
                }
                else
                {
                    h = mix(h, 0x300 | Math.min(2, txn.recoveryBallots()));
                }
            }

            // the configuration's roles
            boolean full = plan.shards != null;
            if (plan.shards != null)
                for (Shard shard : plan.shards) full &= shard.fastPathElectorateSize == shard.nodes.size();
            h = mix(h, (plan.txnId.hasPrivilegedCoordinator() ? 2 : 0) | (full ? 1 : 0));
        }
        return h;
    }

    static final int CLASSES = 12;

    /** the class of the transaction's local state at the node (see the class comment), as an index */
    private static int classOf(Node node, TxnId txnId, TxnId other)
    {
        Command command = null;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            command = LocalCommands.get(store, txnId);
            if (command != null) break;
        }
        if (command == null)
            return 0;
        int c;
        switch (command.saveStatus().status)
        {
            default: c = 11; break;
            case NotDefined: c = 1; break;
            case PreAccepted: c = txnId.equals(command.executeAt()) ? 2 : 3; break;
            case AcceptedInvalidate: c = 4; break;
            case AcceptedMedium: case AcceptedSlow: c = 5; break;
            case PreCommitted: case Committed: c = 6; break;
            case Stable: c = 7; break;
            case PreApplied: case Applied: c = 8; break;
            case Invalidated: c = 9; break;
            case Truncated: c = 10; break;
        }
        boolean promised = command.promised().compareTo(Ballot.ZERO) > 0;
        boolean dep = other != null && command.partialDeps() != null && command.partialDeps().contains(other);
        return c + CLASSES * ((promised ? 1 : 0) + (dep ? 2 : 0));
    }
}
