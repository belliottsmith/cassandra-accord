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

package accord.topology;

import com.google.common.annotations.VisibleForTesting;

import accord.api.TopologySorter;
import accord.coordinate.tracking.QuorumTracker;
import accord.local.Node;
import accord.primitives.Ranges;
import accord.primitives.Unseekables;
import accord.utils.Invariants;
import accord.utils.SimpleBitSet;

import static accord.coordinate.tracking.RequestStatus.Success;
import static accord.primitives.AbstractRanges.UnionMode.MERGE_ADJACENT;
import static accord.primitives.Routables.Slice.Minimal;
import static accord.topology.SelectShards.ALL;

public final class ActiveEpoch
{
    final Node.Id self;
    final Topology all, live, local;

    public final Ranges addedRanges, removedRanges;

    private final EpochReady epochReady;

    final QuorumTracker quorumReadyTracker;
    final SimpleBitSet shardQuorumReady, receivedNodeReady;
    private volatile Ranges quorumReady;

    private volatile Ranges closed = Ranges.EMPTY, retired = Ranges.EMPTY;
    private volatile boolean allRetired;

    public boolean allRetired()
    {
        if (allRetired)
            return true;

        if (!retired.containsAll(all.ranges))
            return false;

        Invariants.require(closed.containsAll(all.ranges));
        allRetired = true;
        return true;
    }

    ActiveEpoch(Node.Id self, Topology all, EpochReady epochReady, TopologySorter sorter, Ranges prevRanges)
    {
        this.self = self;
        this.all = Invariants.requireArgument(all, !all.isSubset());
        this.live = all.selectLive();
        this.epochReady = epochReady;
        this.local = all.forNode(self).trim();
        this.shardQuorumReady = SimpleBitSet.allocate(all.shards.length);
        this.receivedNodeReady = SimpleBitSet.allocate(all.nodes.size());
        if (all.isEmpty()) this.quorumReadyTracker = null;
        else this.quorumReadyTracker = new QuorumTracker(new Topologies.Single(sorter, all));

        this.addedRanges = all.ranges.without(prevRanges).mergeTouching();
        this.removedRanges = prevRanges.mergeTouching().without(all.ranges);
        this.quorumReady = addedRanges;
    }

    /**
     * Rebuild an existing epoch around a rewritten (e.g. hard-removal adjusted) topology. The readiness tracker is
     * rebuilt over the new topology, and the ready reports received so far are replayed into it, so that readiness is
     * judged against the current quorum rather than the one in place when this epoch was first published.
     */
    ActiveEpoch(Node.Id node, Topology all, SimpleBitSet shardQuorumReady, SimpleBitSet receivedNodeReady, TopologySorter sorter, Ranges addedRanges, Ranges removedRanges, EpochReady epochReady, Ranges quorumReady, Ranges closed, Ranges retired)
    {
        this.self = node;
        this.all = Invariants.requireArgument(all, !all.isSubset());
        this.live = all.selectLive();
        this.local = all.forNode(node).trim();
        this.shardQuorumReady = shardQuorumReady;
        this.receivedNodeReady = receivedNodeReady;
        this.quorumReadyTracker = all.isEmpty() ? null : new QuorumTracker(new Topologies.Single(sorter, all));
        this.addedRanges = addedRanges;
        this.removedRanges = removedRanges;
        this.epochReady = epochReady;
        this.quorumReady = quorumReady;
        this.closed = closed;
        this.retired = retired;
        replayNodeReady();
    }

    /**
     * Replay the ready reports we have already received into the current tracker, so that rewriting the topology
     * does not discard readiness.
     */
    private void replayNodeReady()
    {
        if (quorumReadyTracker == null)
            return;

        for (int i = receivedNodeReady.nextSetBit(0) ; i >= 0 ; i = receivedNodeReady.nextSetBit(i + 1))
            recordReady(all.nodes.get(i));
    }

    boolean isQuorumReady()
    {
        return quorumReadyTracker == null
               || quorumReadyTracker.hasReachedQuorum()
               || quorumReady.containsAll(all.ranges);
    }

    /**
     * determine if sync has completed for all shards intersecting with the given keys
     */
    boolean isQuorumReady(Unseekables<?> intersect)
    {
        return quorumReady.containsAll(intersect);
    }

    public Ranges quorumReady()
    {
        return quorumReady;
    }

    public Ranges closed()
    {
        return closed;
    }

    public Ranges retired()
    {
        return retired;
    }

    public EpochReady epochReady()
    {
        return epochReady;
    }

    boolean onReadyToCoordinate(Node.Id node)
    {
        if (quorumReadyTracker == null)
            return true;

        int index = all.nodes.indexOf(node);
        if (index < 0)
            return true;

        if (receivedNodeReady.get(index))
            return false;

        receivedNodeReady.set(index);
        recordReady(node);
        return true;
    }

    private void recordReady(Node.Id node)
    {
        // a hard removed replica is externally guaranteed never to reply; any report we have received from it was
        // sent before it was removed, so it must not count towards the (possibly smaller) quorum that now applies
        if (all.hardRemoved.contains(node))
            return;

        if (quorumReadyTracker.recordSuccess(node) == Success)
        {
            quorumReady = all.ranges.mergeTouching();
        }
        else
        {
            // loop over each current shard, and test if its ranges are complete
            for (int i = 0; i < all.shards.length; ++i)
            {
                if (quorumReadyTracker.get(i).hasReachedQuorum() && !shardQuorumReady.get(i))
                {
                    quorumReady = quorumReady.union(MERGE_ADJACENT, Ranges.of(all.shards[i].range));
                    shardQuorumReady.set(i);
                }
            }
        }
    }

    // returns those ranges that weren't already closed, so that they can be propagated to lower epochs
    Ranges recordClosed(Ranges ranges)
    {
        ranges = ranges.without(closed);
        if (ranges.isEmpty())
            return ranges;
        Ranges add = ranges.slice(all.ranges, Minimal);
        closed = closed.union(MERGE_ADJACENT, add);
        Invariants.require(closed.mergeTouching() == closed);
        return ranges.without(addedRanges);
    }

    // returns those ranges that weren't already retired, so that they can be propagated to lower epochs
    Ranges recordRetired(Ranges ranges)
    {
        ranges = ranges.without(retired);
        if (ranges.isEmpty())
            return ranges;
        quorumReady = quorumReady.union(MERGE_ADJACENT, ranges);
        Ranges add = ranges.slice(all.ranges, Minimal);
        closed = closed.union(MERGE_ADJACENT, add);
        retired = retired.union(MERGE_ADJACENT, add);
        Invariants.require(closed.mergeTouching() == closed);
        Invariants.require(retired.mergeTouching() == retired);
        return ranges.without(addedRanges);
    }

    public Topology all()
    {
        return all;
    }

    public Topology live()
    {
        return live;
    }

    public Topology get(SelectShards select)
    {
        return select == ALL ? all : live;
    }

    public Topology local()
    {
        return local;
    }

    public long epoch()
    {
        return all.epoch;
    }

    @Override
    public String toString()
    {
        return "EpochState{" +
               "epoch=" + all.epoch() +
               '}';
    }

    @VisibleForTesting
    public static ActiveEpoch unsafeNew(Node.Id self, Topology global, EpochReady epochReady, TopologySorter sorter, Ranges prevRanges)
    {
        return new ActiveEpoch(self, global, epochReady, sorter, prevRanges);
    }
}
