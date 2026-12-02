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
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.local.BootstrapReason;
import accord.local.Command;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.RedundantStatus;
import accord.local.durability.DurabilityResult;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.messages.AbstractRequest;
import accord.messages.ApplyThenWaitUntilApplied;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Status;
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
import static accord.impl.InMemoryCommandStore.inMemory;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.local.RedundantStatus.Property.QUORUM_APPLIED;
import static accord.local.RedundantStatus.Property.UNREADY;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.TxnId.Cardinality.cardinality;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A sync point may omit a transaction T decided by an earlier sync point once T is QUORUM_APPLIED, as T's recovery
 * must then find its outcome. This requires every recovery quorum to include a replica that knows T's outcome. A
 * replica whose bootstrap (here a CATCHUP rebootstrap) is after T applies a later sync point without waiting for T,
 * yet counts towards that sync point's quorum, so QUORUM_APPLIED might overstate who knows T's outcome.
 * <p>
 * One shard, replicas {1,2,3}, all in the fast-path electorate; node 4 replicates an unrelated range only, and
 * coordinates T.
 * <ol>
 * <li>T (single-key write) takes the fast path, but only 2 receives Stable/Apply; 1 and 3 hold it PreAccepted.</li>
 * <li>3 rebootstraps (CATCHUP), so it is UNREADY for T.</li>
 * <li>A durability sync point X is applied by {2,3}, with 1's request dropped, so QUORUM_APPLIED covers T.</li>
 * </ol>
 * At that point some replica of every recovery quorum must know T's outcome: with 3 UNREADY, both 1 and 2 must.
 * This holds because 3's bootstrap sync point depends on T, and must be applied by a minority quorum of the other
 * replicas ((rf+1)/2, which intersects every recovery quorum), so 1 learns T's outcome before 3 becomes UNREADY.
 * If 1 cannot learn T's outcome, 3's bootstrap does not complete.
 */
public class SyncPointQuorumAppliedBehindRebootstrapTest
{
    private static final int TIMEOUT_SECONDS = 10;

    private static TxnId txnIdOf(Message m)
    {
        return m instanceof AbstractRequest ? ((AbstractRequest<?, ?>) m).txnId : null;
    }

    private static Command command(Node node, RoutingKey key, TxnId txnId)
    {
        CommandStore store = node.unsafeForKey(key);
        if (!inMemory(store).hasCommand(txnId))
            return null;
        return inMemory(store).command(txnId).value();
    }

    private static boolean knowsOutcome(Node node, RoutingKey key, TxnId txnId)
    {
        Command command = command(node, key, txnId);
        return command != null && (command.hasBeen(Status.Applied) || command.hasBeen(Status.Invalidated) || command.hasBeen(Status.Truncated));
    }

    private static boolean status(CommandStore store, TxnId txnId, RoutingKey key, RedundantStatus.Property property) throws Exception
    {
        return getUninterruptibly(store.chain(() -> store.unsafeGetRedundantBefore().status(txnId, null, key).all(property)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    @Test
    void quorumAppliedMustImplyOutcomeKnownAtRecoveryQuorum() throws Throwable
    {
        Range range = range(0, 1000);
        Topology topology = topology(1, shard(range, idList(1, 2, 3), idSet(1, 2, 3)),
                                        shard(range(1000, 2000), idList(1, 2, 4), idSet(1, 2, 4)));
        Keys keys = keys(150);
        RoutingKey key = keys.get(0).toUnseekable();
        Set<Id> voters = Set.of(id(1), id(3));

        try (MockCluster cluster = MockCluster.builder().nodes(4).topology(topology).build())
        {
            // no background durability rounds, so the only sync points are ours and the bootstrap's
            for (Node node : cluster)
                node.durability().shards().setShardCycleTime(5, TimeUnit.MINUTES);

            Node n3 = cluster.get(3), n4 = cluster.get(4);
            Ranges ranges = Ranges.of(range);
            TxnId t = n4.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key, cardinality(keys));

            // phase 1: T's PreAccept reaches every replica, but nothing else about T reaches 1 or 3
            // phase 3: X's ApplyThenWaitUntilApplied does not reach 1
            AtomicInteger phase = new AtomicInteger(1);
            TxnId[] x = new TxnId[1];
            ThreadLocal<Id> receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> true, to -> { receiver.set(to); return true; }, m -> {
                if (!(m instanceof Request))
                    return false;
                TxnId txnId = txnIdOf(m);
                if (phase.get() == 1)
                    return t.equals(txnId) && voters.contains(receiver.get()) && !(m instanceof PreAccept);
                if (phase.get() == 3)
                    return m instanceof ApplyThenWaitUntilApplied && receiver.get().equals(id(1)) && x[0] != null && x[0].equals(txnId);
                return false;
            });

            // 1. T: fast path, applied only at 2
            getUninterruptibly(n4.coordinate(t, writeTxn(keys)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            spinUntilSuccess(() -> {
                Command c = command(cluster.get(2), key, t);
                assertTrue(c.hasBeen(Status.Applied), "2: " + c.saveStatus());
                assertEquals(t, c.executeAt(), "T must be fast path committed");
                assertFalse(c.durability().isDurablyCommitted(), "T must not be durable");
            }, TIMEOUT_SECONDS);
            for (Id id : voters)
                assertEquals(Status.PreAccepted, command(cluster.get(id), key, t).status(), "precondition: " + id + " must hold T PreAccepted");

            // 2. 3 rebootstraps; replicas may otherwise communicate freely, so 1 may learn T's outcome
            phase.set(2);
            getUninterruptibly(n3.commandStores().rebootstrap(n3, BootstrapReason.CATCHUP).reads, 3 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            CommandStore store3 = n3.unsafeForKey(key);
            assertTrue(status(store3, t, key, UNREADY), "precondition: 3 must be UNREADY for T: " + store3.unsafeGetRedundantBefore());

            // 3. X, applied by {2,3}
            phase.set(3);
            x[0] = n3.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            SyncPoint syncPoint = getUninterruptibly(CoordinateSyncPoint.exclusive(n3, x[0], ranges), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            DurabilityResult result = getUninterruptibly(ExecuteSyncPoint.coordinate(n3, syncPoint, 1).onDone(), 2 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(SyncRemote.QuorumAndWaitedForAll, result.min.remote, "precondition: " + result);
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(1, 2, 3))
                    assertTrue(status(node.unsafeForKey(key), t, key, QUORUM_APPLIED), "precondition: " + node.id() + " must consider T QUORUM_APPLIED");
            }, TIMEOUT_SECONDS);

            // 3 is UNREADY for T, so {1,3} is a recovery quorum only one member of which can know T's outcome
            TreeSet<Id> know = new TreeSet<>();
            for (Node node : cluster.nodes(1, 2, 3))
            {
                if (knowsOutcome(node, key, t))
                    know.add(node.id());
            }
            assertTrue(know.contains(id(1)) && know.contains(id(2)),
                       "T=" + t + " is QUORUM_APPLIED but only " + know + " know its outcome; 3=" + command(n3, key, t).saveStatus());
        }
    }
}
