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

package accord.coordinate;

import java.util.function.BiConsumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import accord.api.ExclusiveAsyncExecutor;
import accord.api.ProtocolModifiers.Faults;
import accord.api.VisibleForImplementation;
import accord.coordinate.tracking.AbstractTracker;
import accord.coordinate.tracking.QuorumTracker;
import accord.local.Node;
import accord.messages.GetMaxConflict;
import accord.messages.GetMaxConflict.GetMaxConflictOk;
import accord.primitives.FullRoute;
import accord.primitives.Routables;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.ActiveEpoch;
import accord.topology.ActiveEpochs;
import accord.topology.Shard;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.topology.TopologyIncompatible;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;
import accord.utils.async.Cancellable;

import static accord.coordinate.tracking.RequestStatus.Failed;
import static accord.coordinate.tracking.RequestStatus.Success;
import static accord.topology.SelectShards.ALL;
import static accord.topology.SelectShards.LIVE;

/**
 * Calculate the maximum TxnId that could have been agreed before this operation started
 */
@VisibleForImplementation
public class CoordinateMaxConflict extends AbstractCoordinatePreAccept<Timestamp, GetMaxConflictOk, Void>
{
    final QuorumTracker tracker;
    Timestamp maxConflict;
    long executeAtEpoch;

    private CoordinateMaxConflict(Node node, ExclusiveAsyncExecutor executor, Topologies topologies, FullRoute<?> route, long executeAtEpoch, Timestamp maxConflict, BiConsumer<? super Timestamp, Throwable> callback)
    {
        super(node, executor, topologies, route, TxnId.NONE, callback);
        this.maxConflict = maxConflict;
        this.executeAtEpoch = executeAtEpoch;
        this.tracker = new QuorumTracker(topologies);
    }

    public static AsyncChain<Timestamp> maxConflict(Node node, Routables<?> keysOrRanges)
    {
        return new AsyncChains.Head<>()
        {
            @Override
            protected @Nullable Cancellable start(BiConsumer<? super Timestamp, Throwable> callback)
            {
                maxConflict(node, keysOrRanges, callback);
                return null;
            }
        };
    }

    public static void maxConflict(Node node, Routables<?> keysOrRanges, BiConsumer<? super Timestamp, Throwable> callback)
    {
        CoordinateMaxConflict coordinate;
        try
        {
            ActiveEpochs active = node.topology().active();
            long epoch = active.maxEpoch(Long.MIN_VALUE, ActiveEpoch::all, keysOrRanges);
            FullRoute<?> route = node.computeRoute(epoch, keysOrRanges, active);
            Topologies topologies = active.withUnsyncedEpochs(route, epoch, epoch, ALL);
            coordinate = new CoordinateMaxConflict(node, node.someExclusiveExecutor(), topologies, route, epoch, Timestamp.NONE, callback);
        }
        catch (Throwable t)
        {
            callback.accept(null, t);
            return;
        }
        coordinate.start();
    }

    @Override
    void start()
    {
        super.start();
        contact((to, nodeStatus) -> nodeStatus.isUnavailable() ? null : new GetMaxConflict(to, topologies, scope, executeAtEpoch));
    }

    @Override
    void onSuccessInternal(Node.Id from, int fromIndex, GetMaxConflictOk reply)
    {
        maxConflict = Faults.maxConflictMergeNotMax ? Timestamp.max(reply.maxConflict, maxConflict) : Timestamp.mergeMax(reply.maxConflict, maxConflict);
        executeAtEpoch = Math.max(executeAtEpoch, reply.latestEpoch);

        if (tracker.recordSuccess(from) == Success)
            onPreAcceptedOrNewEpoch();
    }

    @Override
    void onFailureInternal(Node.Id from, int fromIndex, Throwable failure)
    {
        recordFailure(failure);
        if (tracker.recordFailure(from) == Failed)
            finishOnFailure();
    }

    @Override
    void onNewEpochTopologyMismatch(TopologyIncompatible mismatch)
    {
        finishOnFailure(mismatch);
    }

    @Override
    long executeAtEpoch()
    {
        return executeAtEpoch;
    }

    @Override
    void onPreAccepted()
    {
        long currentEpoch = topologies.currentEpoch();
        if (executeAtEpoch > currentEpoch)
        {
            Topologies topologies;
            try { topologies = node.topology().active().preciseEpochs(scope, currentEpoch, executeAtEpoch, LIVE); }
            catch (Throwable t)
            {
                finishOnFailure(t);
                return;
            }

            if (!sameReplicas(topologies, this.topologies.current()) && !Faults.coordinateMaxConflictWithTopologyChange)
            {
                BiConsumer<? super Timestamp, Throwable> callback = finishAndTakeCallback();
                CoordinateMaxConflict coordinate;
                try { coordinate = new CoordinateMaxConflict(node, executor, topologies, scope, executeAtEpoch, maxConflict, callback); }
                catch (Throwable t)
                {
                    callback.accept(null, t);
                    return;
                }
                coordinate.start();
                return;
            }
        }
        finishWithSuccess(maxConflict);
    }

    /**
     * A transaction agreed in a newer epoch was agreed by a quorum of that epoch's replicas of its shard, which the
     * quorums we have of {@code current} are only guaranteed to intersect if every shard has the same replicas. It is
     * not enough that the set of nodes is unchanged, as replicas may move between shards.
     */
    private static boolean sameReplicas(Topologies newer, Topology current)
    {
        for (int i = 0 ; i < newer.size() ; ++i)
        {
            Topology topology = newer.get(i);
            if (topology.epoch() == current.epoch())
                continue;

            if (topology.size() != current.size())
                return false;

            for (int j = 0 ; j < topology.size() ; ++j)
            {
                Shard a = topology.get(j), b = current.get(j);
                if (!a.range.equals(b.range) || !a.nodes.equals(b.nodes))
                    return false;
            }
        }
        return true;
    }

    @Nonnull
    @Override
    public AbstractTracker<?> tracker()
    {
        return tracker;
    }
}
