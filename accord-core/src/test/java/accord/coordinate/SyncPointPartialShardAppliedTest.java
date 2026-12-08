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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.RedundantStatus;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.SetShardDurable;
import accord.local.durability.DurabilityResult;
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
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topology;
import static accord.impl.IntKey.range;
import static accord.impl.IntKey.routing;
import static accord.local.RedundantStatus.Property.QUORUM_APPLIED;
import static accord.local.RedundantStatus.Property.SHARD_APPLIED;
import static accord.primitives.Status.Durability.HasOutcome.Universal;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;
import static accord.primitives.TxnId.Cardinality.cardinality;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A sync point may be recorded as applied at the shard (SHARD_APPLIED) for only some of its ranges: a durability
 * request retries only the ranges that have not yet met its requirement, and announces Universal durability only for
 * the ranges of that attempt. So a replica may report the sync point as its dependency bound (SHARD_BOUND) on one range
 * and as a plain dependency on another, and the flag spreads to the latter when the deps are merged.
 * <p>
 * This is safe: the flag is only ever consumed as a bound to report as a dependency (WITNESSED_SHARD_BOUND feeds only
 * {@code Bounds.depBound}, and implies nothing else), and any decided sync point - which one applied at the shard
 * anywhere is - transitively depends on every earlier conflicting transaction on all of its ranges.
 */
public class SyncPointPartialShardAppliedTest
{
    private static final int TIMEOUT_SECONDS = 10;
    private static final Range R1 = range(0, 100), R2 = range(100, 200);
    // 3 replicates only r1, and 4 only r2, so that a message to 3 concerns only r1
    private static final Topology TOPOLOGY = topology(1, shard(R1, idList(1, 2, 3)), shard(R2, idList(1, 2, 4)));
    private static final RoutingKey K1 = routing(50), K2 = routing(150);

    @Test
    void shardAppliedForSomeRanges() throws Throwable
    {
        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(TOPOLOGY).build())
        {
            for (Node node : cluster)
                node.durability().stop();

            // the first attempt does not apply the sync point at 3, so reaches All only on r2
            AtomicBoolean dropApplyToThree = new AtomicBoolean(true);
            Set<Ranges> universal = ConcurrentHashMap.newKeySet();
            ThreadLocal<Node.Id> receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> true, to -> { receiver.set(to); return true; }, m -> {
                if (m instanceof SetShardDurable && ((SetShardDurable) m).durability == Universal)
                    universal.add(((SetShardDurable) m).syncPoint.route.toRanges());
                return m instanceof ApplyThenWaitUntilApplied && dropApplyToThree.get() && receiver.get().equals(id(3));
            });

            Node n1 = cluster.get(1);
            Ranges ranges = Ranges.of(R1, R2);
            TxnId syncId = n1.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            SyncPoint syncPoint = getUninterruptibly(CoordinateSyncPoint.exclusive(n1, syncId, ranges), TIMEOUT_SECONDS, TimeUnit.SECONDS);

            DurabilityResult first = getUninterruptibly(ExecuteSyncPoint.coordinate(n1, syncPoint, 1).onDone(), 3 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(SyncRemote.All, first.achieved.get(K2).remote, "precondition: r2 must reach All: " + first);
            assertTrue(first.achieved.get(K1).remote.compareTo(SyncRemote.All) < 0, "precondition: r1 must not reach All: " + first);

            // as DurabilityQueue does when a request requiring All has achieved it only on r2: retry the rest
            dropApplyToThree.set(false);
            DurabilityResult second = getUninterruptibly(ExecuteSyncPoint.coordinate(n1, syncPoint.without(Ranges.of(R2)), n1.someExclusiveExecutor(), 2).onDone(), 3 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(SyncRemote.All, second.min.remote, "precondition: r1 must reach All: " + second);

            assertEquals(Set.of(Ranges.of(R1)), universal, "only the retried range should be announced Universal");
            spinUntilSuccess(() -> {
                RedundantBefore.Bounds b1 = bounds(n1, K1), b2 = bounds(n1, K2);
                assertTrue(status(n1, syncId, K1, SHARD_APPLIED), "the sync point must be SHARD_APPLIED on r1: " + b1);
                assertTrue(status(n1, syncId, K2, QUORUM_APPLIED), "the sync point must be QUORUM_APPLIED on r2: " + b2);
                assertFalse(status(n1, syncId, K2, SHARD_APPLIED), "the sync point must not be SHARD_APPLIED on r2: " + b2);

                // so 1 reports it as its dependency bound on r1 only
                assertNotNull(b1.depBound);
                assertEquals(0, syncId.compareTo(b1.depBound), "1 must report the sync point as its bound on r1: " + b1);
                assertTrue(b1.depBound.is(SHARD_BOUND));
                assertTrue(b2.depBound == null || b2.depBound.compareTo(syncId) < 0, "1 must not report the sync point as its bound on r2: " + b2);
            }, TIMEOUT_SECONDS);

            // a later sync point depends on it on both ranges, and the flag (held per TxnId) spreads to r2
            SyncPoint later = getUninterruptibly(CoordinateSyncPoint.exclusive(n1, Ranges.of(R1, R2)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            RangeDeps deps = later.waitFor.rangeDeps;
            int i = deps.indexOf(syncId);
            assertTrue(i >= 0, "the later sync point must depend on the earlier: " + deps);
            assertTrue(deps.ranges(i).intersects(R2), "the later sync point must depend on the earlier on r2: " + deps);
            assertTrue(deps.txnIdWithFlags(i).is(SHARD_BOUND), "the flag must spread to r2: " + deps);
        }
    }

    private static RedundantBefore.Bounds bounds(Node node, RoutingKey key) throws Exception
    {
        CommandStore store = node.unsafeForKey(key);
        return getUninterruptibly(store.chain(() -> store.unsafeGetRedundantBefore().get(key)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static boolean status(Node node, TxnId txnId, RoutingKey key, RedundantStatus.Property property) throws Exception
    {
        CommandStore store = node.unsafeForKey(key);
        return getUninterruptibly(store.chain(() -> store.unsafeGetRedundantBefore().status(txnId, null, key).all(property)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
}
