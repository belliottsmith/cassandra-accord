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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import accord.api.MessageSink;
import accord.api.RoutingKey;
import accord.coordinate.tracking.DurabilityTracker;
import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.RedundantStatus;
import accord.local.durability.DurabilityResult;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.local.Command;
import accord.messages.Apply;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.CheckStatus;
import accord.messages.Commit;
import accord.messages.StableThenRead;
import accord.primitives.Status;
import accord.messages.SetShardDurable;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.SyncPoint;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;

import static accord.Utils.id;
import static accord.Utils.idList;
import static accord.Utils.idSet;
import static accord.Utils.shard;
import static accord.Utils.spinUntilSuccess;
import static accord.Utils.topologies;
import static accord.Utils.topology;
import static accord.coordinate.CoordinationAdapter.Adapters.exclusiveSyncPoint;
import static accord.impl.InMemoryCommandStore.inMemory;
import static accord.impl.IntKey.range;
import static accord.impl.IntKey.routing;
import static accord.local.RedundantStatus.Property.QUORUM_APPLIED;
import static accord.primitives.TxnId.Cardinality.cardinality;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A sync point applied by a quorum lets replicas record QUORUM_APPLIED, which promises that every transaction before it
 * has applied (or been invalidated) at a quorum, so that any recovery quorum - which is always of the transaction's
 * own epoch - meets a replica that knows its outcome. A sync point in epoch e may follow a transaction in an earlier
 * epoch whose replicas have since changed, so its quorum must also cover every earlier epoch, until that epoch is
 * retired (a sync point of a later epoch has applied at every replica of it).
 */
public class SyncPointDurabilityPriorEpochsTest
{
    private static final int TIMEOUT_SECONDS = 10;
    private static final Range RANGE = range(0, 100);
    private static final Range RANGE_E2E = range(0, 1000);
    // the range moves one replica at a time: {1,2,3} -> {2,3,4} -> {3,4,5}
    private static final Topology T1 = topology(1, shard(RANGE, idList(1, 2, 3)));
    private static final Topology T2 = topology(2, shard(RANGE, idList(2, 3, 4)));
    private static final Topology T3 = topology(3, shard(RANGE, idList(3, 4, 5)));

    private static List<Long> epochs(Topologies topologies)
    {
        List<Long> epochs = new ArrayList<>();
        for (int i = 0 ; i < topologies.size() ; ++i)
            epochs.add(topologies.get(i).epoch());
        return epochs;
    }

    @Test
    void executionCoversPriorEpochsUntilRetired() throws Throwable
    {
        Node node = accord.Utils.createNode(id(3), T1, Mockito.mock(MessageSink.class), new MockCluster.Clock(0), new TestAgent.RethrowAgent());
        node.topology().reportTopology(T2);
        node.topology().reportTopology(T3);
        for (Topology topology : new Topology[] { T1, T2, T3 })
        {
            for (Node.Id id : topology.nodes())
                node.topology().onReadyToCoordinate(id, topology.epoch());
        }

        TxnId syncId = new TxnId(3, 1, Txn.Kind.ExclusiveSyncPoint, Domain.Range, id(3));
        FullRoute<?> route = node.computeRoute(syncId, Ranges.of(RANGE));
        assertEquals(List.of(3L, 2L, 1L), epochs(exclusiveSyncPoint().forExecution(node, route, syncId, syncId, Deps.NONE)),
                     "a sync point must be applied in every earlier epoch that is not retired");

        // a retired epoch need no longer be covered, and once every earlier epoch is retired it is discarded
        node.topology().onEpochRetired(Ranges.of(RANGE), 1);
        assertEquals(List.of(3L, 2L), epochs(exclusiveSyncPoint().forExecution(node, route, syncId, syncId, Deps.NONE)),
                     "once epoch 1 is retired, it need not be included");

        // a sync point of epoch 3 that applies at every replica retires epoch 2, as the range is live in epoch 3
        node.topology().onEpochRetired(Ranges.of(RANGE), new TxnId(3, 2, Txn.Kind.ExclusiveSyncPoint, Domain.Range, id(3)));
        assertEquals(List.of(3L), epochs(exclusiveSyncPoint().forExecution(node, route, syncId, syncId, Deps.NONE)),
                     "once epoch 2 is retired, it need not be included");
    }

    /**
     * Replicas {3,4} are a quorum of epoch 2 but not of epoch 1, which {1,2} (say) may have committed a transaction in.
     */
    @Test
    void quorumMustBeReachedInEveryEpoch()
    {
        Topologies topologies = topologies(T2, T1);
        DurabilityTracker tracker = new DurabilityTracker(topologies);
        tracker.recordSuccess(id(3));
        tracker.recordSuccess(id(4));
        assertFalse(tracker.hasQuorumSuccess(), "a quorum of epoch 2 alone must not suffice");
        // the durability we report is the least of every epoch's: only one replica of epoch 1 has succeeded
        assertEquals(SyncRemote.NoRemote, remote(tracker));

        tracker.recordSuccess(id(2));
        assertTrue(tracker.hasQuorumSuccess());
        assertEquals(SyncRemote.Quorum, remote(tracker));
    }

    /**
     * End to end: in epoch 2 the range shrinks from {1,2,3,4,5} to {3,4,5}. While epoch 1 is not retired, a sync point
     * of epoch 2 applied by {4,5}, a quorum of epoch 2 but only two of epoch 1's five replicas, must not be reported
     * durable at a quorum, as a transaction of epoch 1 may have been committed by {1,2,3}.
     */
    @Test
    void quorumAppliedCoversPriorEpoch() throws Throwable
    {
        Topology t1 = topology(1, shard(RANGE_E2E, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)));
        Topology t2 = topology(2, shard(RANGE_E2E, idList(3, 4, 5), idSet(3, 4, 5)));
        RoutingKey key = routing(150);
        Ranges ranges = Ranges.of(RANGE_E2E);

        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(t1).setFetchTopology(epoch -> epoch == 2 ? t2 : null).build())
        {
            // no background durability rounds, so the only sync points are ours
            for (Node node : cluster)
                node.durability().shards().setShardCycleTime(5, TimeUnit.MINUTES);

            // no sync point is applied at 1 or 2, so epoch 1 is not retired
            Set<Node.Id> dropSyncPointApplyTo = ConcurrentHashMap.newKeySet();
            dropSyncPointApplyTo.add(id(1));
            dropSyncPointApplyTo.add(id(2));
            Set<TxnId> reportedDurable = ConcurrentHashMap.newKeySet();
            ThreadLocal<Node.Id> receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> true, to -> { receiver.set(to); return true; }, m -> {
                if (m instanceof SetShardDurable)
                    reportedDurable.add(((SetShardDurable) m).txnId);
                return m instanceof ApplyThenWaitUntilApplied && dropSyncPointApplyTo.contains(receiver.get());
            });

            for (Node node : cluster)
                node.topology().reportTopology(t2);
            for (Node node : cluster)
                getUninterruptibly(node.topology().await(2, null), TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Node n4 = cluster.get(4);
            // X: applied by {4,5}
            dropSyncPointApplyTo.add(id(3));
            Durable x = executeSyncPoint(n4, ranges);
            assertTrue(x.result.min.remote.compareTo(SyncRemote.Quorum) < 0, "a quorum of epoch 2 alone must not suffice: " + x.result);
            // (a later sync point applied at a quorum of both epochs may yet make X QUORUM_APPLIED, but X must not)
            assertFalse(reportedDurable.contains(x.syncId), "X must not be reported durable");

            // X': applied by {3,4,5}, a quorum of both epochs
            dropSyncPointApplyTo.remove(id(3));
            Durable x2 = executeSyncPoint(n4, ranges);
            assertTrue(x2.result.min.remote.compareTo(SyncRemote.Quorum) >= 0, "a quorum of both epochs must suffice: " + x2.result);
            spinUntilSuccess(() -> {
                assertTrue(reportedDurable.contains(x2.syncId), "X' must be reported durable");
                for (Node node : cluster.nodes(3, 4, 5))
                    assertTrue(status(node, x2.syncId, key, QUORUM_APPLIED), node.id() + " must consider X' QUORUM_APPLIED");
            }, TIMEOUT_SECONDS);
        }
    }

    /**
     * A sync point of epoch 2 committed only by {4,5}, a quorum of epoch 2 but disjoint from epoch 1's quorum {1,2,3},
     * must not become durably committed (and so enter MaxDecidedRX) while epoch 1 is not retired: a later sync point
     * could then omit a transaction of epoch 1 that it decided, whose recovery quorum {1,2,3} knows of no decision.
     * CheckStatus to 3 is dropped, so that a CheckShards of epoch 2 hears only from {4,5}.
     */
    @Test
    void durablyCommittedCoversPriorEpoch() throws Throwable
    {
        Topology t1 = topology(1, shard(RANGE_E2E, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)));
        Topology t2 = topology(2, shard(RANGE_E2E, idList(3, 4, 5), idSet(3, 4, 5)));
        RoutingKey key = routing(150);
        Ranges ranges = Ranges.of(RANGE_E2E);

        try (MockCluster cluster = MockCluster.builder().nodes(5).topology(t1).setFetchTopology(epoch -> epoch == 2 ? t2 : null).build())
        {
            for (Node node : cluster)
                node.durability().stop();

            // no sync point is applied at 1 or 2, so epoch 1 is not retired
            Set<Node.Id> notCommitted = Set.of(id(1), id(2), id(3));
            AtomicBoolean commitOnlyAtFourAndFive = new AtomicBoolean();
            ThreadLocal<Node.Id> sender = new ThreadLocal<>(), receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> { sender.set(from); return true; }, to -> { receiver.set(to); return true; }, m -> {
                Node.Id to = receiver.get();
                if (!commitOnlyAtFourAndFive.get())
                    return m instanceof ApplyThenWaitUntilApplied && (to.equals(id(1)) || to.equals(id(2)));
                // 3 neither answers nor fetches (so it never learns the sync point is committed)
                if (m instanceof CheckStatus)
                    return to.equals(id(3)) || sender.get().equals(id(3));
                return (m instanceof Commit || m instanceof Apply || m instanceof ApplyThenWaitUntilApplied || m instanceof StableThenRead)
                       && notCommitted.contains(to);
            });

            for (Node node : cluster)
                node.topology().reportTopology(t2);
            for (Node node : cluster)
                getUninterruptibly(node.topology().await(2, null), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            // let the replicas of epoch 2 catch up, so that their sync points do not contend with ours
            for (Node node : cluster.nodes(3, 4, 5))
                getUninterruptibly(node.topology().epochReady(2, ready -> ready.reads), 3 * TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Node n4 = cluster.get(4);
            commitOnlyAtFourAndFive.set(true);
            TxnId syncId = coordinateSyncPoint(n4, ranges).syncId;
            assertEquals(List.of(2L, 1L), epochs(exclusiveSyncPoint().forExecution(n4, n4.computeRoute(syncId, ranges), syncId, syncId, Deps.NONE)),
                         "precondition: epoch 1 must not be retired");
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(4, 5))
                    assertTrue(command(node, key, syncId).hasBeen(Status.Applied), node.id() + " must apply the sync point");
            }, TIMEOUT_SECONDS);

            // give the progress log time to try to settle the sync point's durability
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3 * TIMEOUT_SECONDS);
            while (System.nanoTime() < deadline)
            {
                for (Node node : cluster.nodes(3, 4, 5))
                {
                    Command command = command(node, key, syncId);
                    boolean committed = command != null && command.hasBeen(Status.Committed);
                    assertEquals(!node.id().equals(id(3)), committed, () -> node.id() + ": " + command.saveStatus());
                    assertFalse(committed && command.durability().isDurablyCommitted(),
                                () -> node.id() + " must not consider the sync point durably committed: " + command.durability());
                }
                Thread.sleep(100);
            }

            // once epoch 1 can apply it, the sync point becomes durable without any inference (by its coordinator's
            // Persist or, if that has given up, by recovery's), and the progress log can stop tracking it
            commitOnlyAtFourAndFive.set(false);
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(3, 4, 5))
                {
                    Command command = command(node, key, syncId);
                    assertTrue(command != null && command.durability().isDurablyCommitted(), () -> node.id() + " must learn the sync point is durably committed: " + (command == null ? null : command.durability()));
                }
            }, 9 * TIMEOUT_SECONDS);
        }
    }

    private static Command command(Node node, RoutingKey key, TxnId txnId)
    {
        CommandStore store = node.unsafeForKey(key);
        if (!inMemory(store).hasCommand(txnId))
            return null;
        return inMemory(store).command(txnId).value();
    }

    static class Durable
    {
        final TxnId syncId;
        final DurabilityResult result;

        Durable(TxnId syncId, DurabilityResult result)
        {
            this.syncId = syncId;
            this.result = result;
        }
    }

    private static Durable executeSyncPoint(Node node, Ranges ranges) throws Throwable
    {
        SyncPoint syncPoint = coordinateSyncPoint(node, ranges);
        return new Durable(syncPoint.syncId, getUninterruptibly(ExecuteSyncPoint.coordinate(node, syncPoint, 1).onDone(), 2 * TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    private static SyncPoint coordinateSyncPoint(Node node, Ranges ranges) throws Throwable
    {
        for (int attempt = 0 ; ; ++attempt)
        {
            TxnId syncId = node.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            assertEquals(2, syncId.epoch());
            try
            {
                return getUninterruptibly(CoordinateSyncPoint.exclusive(node, syncId, ranges), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            catch (ExecutionException e)
            {
                // the sync point may be invalidated by contention with another
                if (!(e.getCause() instanceof Invalidated) || attempt >= 3)
                    throw e;
            }
        }
    }

    private static boolean status(Node node, TxnId txnId, RoutingKey key, RedundantStatus.Property property) throws Exception
    {
        CommandStore store = node.unsafeForKey(key);
        return getUninterruptibly(store.chain(() -> store.unsafeGetRedundantBefore().status(txnId, null, key).all(property)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static SyncRemote remote(DurabilityTracker tracker)
    {
        return tracker.results(id(3), true, true, SortedArrayList.ofSorted()).get(routing(50)).remote;
    }
}
