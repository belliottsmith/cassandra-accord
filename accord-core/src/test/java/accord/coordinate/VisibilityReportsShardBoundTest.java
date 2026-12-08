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

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.local.CommandStore;
import accord.local.DepsCalculator.SynchronousDepsCalculator;
import accord.local.ExecutionContext;
import accord.local.FindKeys;
import accord.local.LoadKeys;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.SetShardDurable;
import accord.primitives.Deps;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.RangeDeps;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.SyncPoint;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.local.RedundantStatus.Property.SHARD_APPLIED;
import static accord.primitives.TxnId.Cardinality.cardinality;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A replica reports its dependency bound (an RX applied locally and at the shard) in place of the transactions before
 * it, which it may then truncate. A replica that is ready to coordinate a new epoch must report a complete history,
 * so one without its own history before such a bound, that learns it from the deps of the VisibilitySyncPoint that
 * makes it ready, must report the bound too (see {@link accord.primitives.Timestamp.Flag#SHARD_BOUND}).
 * <p>
 * Epoch 1: the range is replicated by {1,2,3}; T writes a key, and the RX D is applied at every replica, so that 1 and
 * 2 report D in place of T. Epoch 2: 4 replaces 3, and no later sync point reaches every replica, so D remains the
 * bound. Once 4 is ready to coordinate epoch 2, its own dependencies for a new write must include D (or T).
 */
public class VisibilityReportsShardBoundTest
{
    private static final int TIMEOUT_SECONDS = 10;

    @Test
    void readyToCoordinateReportsShardBound() throws Throwable
    {
        Range range = range(0, 1000);
        Topology t1 = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)),
                                  shard(range(1000, 2000), idList(2, 3, 4), idSet(2, 3, 4)));
        Topology t2 = topology(2, shard(range, idList(1, 2, 4), idSet(1, 2, 4)),
                                  shard(range(1000, 2000), idList(2, 3, 4), idSet(2, 3, 4)));
        Keys keys = keys(150);
        RoutingKey key = keys.get(0).toUnseekable();
        Ranges ranges = Ranges.of(range);

        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(t1).setFetchTopology(epoch -> epoch == 2 ? t2 : null).build())
        {
            // no background durability rounds, so the only sync points are ours, the bootstrap's and readiness's
            for (Node node : cluster)
                node.durability().shards().setShardCycleTime(5, TimeUnit.MINUTES);

            Node n1 = cluster.get(1), n4 = cluster.get(4);
            TxnId t = n1.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Domain.Key, cardinality(keys));
            getUninterruptibly(n1.coordinate(t, writeTxn(keys)), TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // D: applied at every replica, so that {1,2,3} report D as their bound
            TxnId d = n1.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            SyncPoint syncPoint = getUninterruptibly(CoordinateSyncPoint.exclusive(n1, d, ranges), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            getUninterruptibly(ExecuteSyncPoint.coordinate(n1, syncPoint, 1).onDone(), 2 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(1, 2, 3))
                {
                    RedundantBefore.Bounds bounds = redundantBefore(node, key).get(key);
                    assertTrue(bounds != null && bounds.depBound != null && d.compareTo(bounds.depBound) == 0, "precondition: " + node.id() + " must report D as its bound: " + bounds);
                }
            }, TIMEOUT_SECONDS);

            // no later sync point reaches every replica (3 stays a replica of epoch 1, which is not retired)
            ThreadLocal<Node.Id> receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> true, to -> { receiver.set(to); return true; },
                                            m -> m instanceof SetShardDurable
                                                 || (m instanceof ApplyThenWaitUntilApplied && receiver.get().equals(id(3))));

            for (Node node : cluster)
                node.topology().reportTopology(t2);
            for (Node node : cluster)
                getUninterruptibly(node.topology().await(2, null), TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // readiness retries every 30s, so allow for a retry
            spinUntilSuccess(() -> {
                RedundantBefore.Bounds bounds = redundantBefore(n4, key).get(key);
                assertTrue(bounds != null && bounds.locallyWitnessedBefore().epoch() >= 2, "4 must become ready to coordinate epoch 2: " + bounds);
            }, 9 * TIMEOUT_SECONDS);

            RedundantBefore.Bounds bounds4 = redundantBefore(n4, key).get(key);
            assertTrue(bounds4.maxBound(SHARD_APPLIED).compareTo(d) < 0, "precondition: 4 must not know D (or later) to be applied at the shard: " + bounds4);

            TxnId n = n4.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Domain.Key, cardinality(keys));
            assertEquals(2, n.epoch());
            Deps deps1 = depsFor(n1, key, n, keys);
            assertFalse(deps1.contains(t), "precondition: 1 must report D in place of T: " + deps1);
            assertTrue(reportsBoundAtLeast(deps1.rangeDeps, d, key), "precondition: 1 must report D in place of T: " + deps1);

            Deps deps4 = depsFor(n4, key, n, keys);
            assertTrue(deps4.contains(t) || reportsBoundAtLeast(deps4.rangeDeps, d, key),
                       "4 is ready to coordinate, so must report T, or a bound at or after D=" + d + " in its place: " + deps4 + "; " + bounds4);
        }
    }

    private static boolean reportsBoundAtLeast(RangeDeps deps, TxnId bound, RoutingKey key)
    {
        for (int i = 0 ; i < deps.txnIdCount() ; ++i)
        {
            TxnId txnId = deps.txnId(i);
            if (txnId.isSyncPoint() && txnId.compareTo(bound) >= 0 && deps.intersects(i, key))
                return true;
        }
        return false;
    }

    private static Deps depsFor(Node node, RoutingKey key, TxnId txnId, Keys keys) throws Exception
    {
        CommandStore store = node.unsafeForKey(key);
        ExecutionContext context = ExecutionContext.contextFor(txnId, null, keys.toParticipants(), LoadKeys.SYNC, FindKeys.CONFLICTS, "Test");
        return getUninterruptibly(store.submit(context, safeStore -> SynchronousDepsCalculator.calculateDeps(safeStore, txnId, keys.toParticipants(), txnId.epoch(), txnId, false)),
                                  TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static RedundantBefore redundantBefore(Node node, RoutingKey key) throws Exception
    {
        CommandStore store = node.unsafeForKey(key);
        return getUninterruptibly(store.chain(store::unsafeGetRedundantBefore), TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
}
