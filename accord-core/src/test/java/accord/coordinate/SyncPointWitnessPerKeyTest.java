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

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;

import accord.api.AsyncExecutor;
import accord.api.MessageSink;
import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.impl.mock.Network;
import accord.impl.mock.SimpleMessageSink;
import accord.local.Command;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.Callback;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.RecoverAwait;
import accord.messages.Request;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.ProgressToken;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Status;
import accord.primitives.SyncPoint;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.topology.Topology;
import accord.utils.async.Cancellable;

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
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.TxnId.Cardinality.cardinality;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A replica must report whether a later sync point witnesses T per key of T, even for keys of one command store: a
 * sync point may witness T on one key only, and be its only decided witness there.
 * <p>
 * One shard, replicas {1..5}, all in the fast-path electorate. T writes keys k and k' of the same command store, and
 * is coordinated by 6, which replicates neither.
 * <ol>
 * <li>T takes the fast path, PreAccepted at {1..4}, but only 1 and 2 receive Stable/Apply (as in
 *     {@link SyncPointOmitsMinorityCommitTest}).</li>
 * <li>D', an RX over a range containing k' only, is committed at {1,2,3} with T as a dependency.</li>
 * <li>D, an RX over the shard, is committed at {1,2,3}: it omits T on k' (decided by D'), but not on k.</li>
 * <li>R, an RX over the shard, has quorum {1,2,5}: it omits T on both keys (decided by D).</li>
 * <li>T is recovered by 3 with quorum {3,4,5}: 3 reports D' and D, and 5 reports R.</li>
 * </ol>
 * R's rejection is discounted by D' on k' and by D on k, so T must not be invalidated. Were 3 to report D as not
 * witnessing T on either key, because it does not on k', nothing would discount R's rejection on k.
 */
public class SyncPointWitnessPerKeyTest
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

    private static boolean isDecidedBy(Node node, RoutingKey key, TxnId t)
    {
        return node.unsafeForKey(key).unsafeGetMaxDecidedRX().get(key).excludeDecided(t);
    }

    private static boolean permit(Id from, Id to, Message m, TxnId t, TxnId[] sync, int phase, Set<Id> committed, Set<Id> votedOnly)
    {
        if (!(m instanceof Request) || from.equals(to))
            return true;
        TxnId txnId = txnIdOf(m);
        if (txnId == null)
            return true;
        if (txnId.equals(t))
        {
            if (phase == 5) // recovery: only among {3,4,5}
                return (votedOnly.contains(from) || from.equals(id(5))) && (votedOnly.contains(to) || to.equals(id(5)));
            if ((committed.contains(to) || to.equals(id(6))) && (committed.contains(from) || from.equals(id(6))))
                return true;
            return phase == 1 && from.equals(id(6)) && votedOnly.contains(to) && m instanceof PreAccept;
        }
        if (phase == 5) // recovery of T may await the sync points, which may propagate freely
            return true;
        if (txnId.equals(sync[0]) || txnId.equals(sync[1])) // D' and D: among {1,2,3}
            return (committed.contains(to) || to.equals(id(3))) && (committed.contains(from) || from.equals(id(3)));
        if (txnId.equals(sync[2])) // R: among {1,2,5}
            return !votedOnly.contains(from) && !votedOnly.contains(to);
        return false;
    }

    @Test
    void recoveryFindsWitnessPerKey() throws Throwable
    {
        Range shard = range(0, 1000);
        Topology topology = topology(1, shard(shard, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)),
                                        shard(range(1000, 2000), idList(1, 2, 6), idSet(1, 2, 6)));
        Keys keys = keys(150, 200);
        RoutingKey k = keys.get(0).toUnseekable(), k2 = keys.get(1).toUnseekable();
        Range k2Only = range(190, 210);
        Set<Id> committed = Set.of(id(1), id(2)), votedOnly = Set.of(id(3), id(4));

        AtomicReference<TxnId> delayToFive = new AtomicReference<>();
        List<Request> delayed = new CopyOnWriteArrayList<>();
        BiFunction<Id, Network, MessageSink> sinks = (self, network) -> new SimpleMessageSink(self, network)
        {
            @Override
            public void send(Id to, Request request)
            {
                if (!delay(to, request))
                    super.send(to, request);
            }

            @Override
            public Cancellable send(Id to, Request request, int attempt, AsyncExecutor executor, Callback callback)
            {
                return delay(to, request) ? () -> {} : super.send(to, request, attempt, executor, callback);
            }

            private boolean delay(Id to, Request request)
            {
                if (!to.equals(id(5)) || !(request instanceof PreAccept) || !((PreAccept) request).txnId.equals(delayToFive.get()))
                    return false;
                delayed.add(request);
                return true;
            }
        };

        try (MockCluster cluster = MockCluster.builder().nodes(6).topology(topology).messageSink(sinks).build())
        {
            for (Node node : cluster)
                node.durability().stop();

            Node n1 = cluster.get(1), n3 = cluster.get(3), n6 = cluster.get(6);
            for (Node node : cluster.nodes(1, 2, 3))
                assertSame(node.unsafeForKey(k), node.unsafeForKey(k2), "precondition: k and k' must share a command store at " + node.id());

            TxnId t = n6.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key, cardinality(keys));
            Txn txnT = writeTxn(keys);
            delayToFive.set(t);

            TxnId[] sync = new TxnId[3]; // D', D, R once allocated
            AtomicInteger phase = new AtomicInteger(1);
            AtomicBoolean acceptSent = new AtomicBoolean();
            AtomicInteger awaitsOfR = new AtomicInteger();
            ThreadLocal<Id> sender = new ThreadLocal<>(), receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> { sender.set(from); return true; },
                                            to -> { receiver.set(to); return true; },
                                            m -> {
                                                if (m instanceof Accept && t.equals(txnIdOf(m)))
                                                    acceptSent.set(true);
                                                if (m instanceof RecoverAwait && sync[2] != null && sync[2].equals(txnIdOf(m)))
                                                    awaitsOfR.incrementAndGet();
                                                return !permit(sender.get(), receiver.get(), m, t, sync, phase.get(), committed, votedOnly);
                                            });

            // 1. T: fast path, Stable/Apply only at 1 and 2
            getUninterruptibly(n6.coordinate(t, txnT), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            spinUntilSuccess(() -> {
                for (Id id : committed)
                {
                    Command c = command(cluster.get(id), k, t);
                    assertTrue(c.hasBeen(Status.Applied), id + ": " + c.saveStatus());
                    assertEquals(t, c.executeAt(), "T must be fast path committed at " + id);
                }
            }, TIMEOUT_SECONDS);
            for (Id id : votedOnly)
                assertEquals(Status.PreAccepted, command(cluster.get(id), k, t).status());
            assertNull(command(cluster.get(5), k, t));
            assertFalse(acceptSent.get(), "T must take the fast path");

            // 2. D' over k' only, durably committed at {1,2,3}
            sync[0] = syncPoint(n1, Ranges.of(k2Only));
            phase.set(2);
            CoordinateSyncPoint.exclusive(n1, sync[0], Ranges.of(k2Only)).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(1, 2, 3))
                {
                    Command c = command(node, k2, sync[0]);
                    assertTrue(c != null && c.hasBeen(Status.Committed) && c.durability().isDurablyCommitted(), node.id() + ": " + c);
                    assertTrue(isDecidedBy(node, k2, t), node.id() + " must consider T decided on k' by D'");
                    assertFalse(isDecidedBy(node, k, t), node.id() + " must not consider T decided on k");
                }
            }, TIMEOUT_SECONDS);

            // 3. D over the shard, durably committed at {1,2,3}: omits T on k' only
            sync[1] = syncPoint(n1, Ranges.of(shard));
            phase.set(3);
            CoordinateSyncPoint.exclusive(n1, sync[1], Ranges.of(shard)).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(1, 2, 3))
                {
                    Command c = command(node, k, sync[1]);
                    assertTrue(c != null && c.hasBeen(Status.Committed) && c.durability().isDurablyCommitted(), node.id() + ": " + c);
                }
                for (Id id : committed)
                    assertTrue(isDecidedBy(cluster.get(id), k, t), id + " must consider T decided on k by D");
            }, TIMEOUT_SECONDS);
            Unseekables<?> dDepOn = command(n3, k, sync[1]).partialDeps().participants(t);
            assertTrue(dDepOn.contains(k) && !dDepOn.contains(k2), "precondition: D must witness T on k only: " + dDepOn);

            // 4. R over the shard with quorum {1,2,5}: omits T on both keys
            sync[2] = syncPoint(n1, Ranges.of(shard));
            phase.set(4);
            SyncPoint r = getUninterruptibly(CoordinateSyncPoint.exclusive(n1, sync[2], Ranges.of(shard)), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            spinUntilSuccess(() -> {
                Command c = command(cluster.get(5), k, sync[2]);
                assertTrue(c != null && c.hasBeen(Status.Stable), "5: " + c);
            }, TIMEOUT_SECONDS);
            assertFalse(r.waitFor.contains(t), "precondition: R must omit T: " + r.waitFor);

            // 5. recover T from 3 with quorum {3,4,5}
            assertFalse(delayed.isEmpty(), "T's PreAccept to 5 must be delayed");
            delayToFive.set(null);
            phase.set(5);
            FullRoute<?> route = (FullRoute<?>) command(n1, k, t).route(); // as T's coordinator chose its home key
            CompletableFuture<Object> outcome = new CompletableFuture<>();
            Recover.recover(n3, t, txnT, route, false, (o, f) -> {
                if (f != null) outcome.completeExceptionally(f);
                else outcome.complete(o);
            });
            Object result;
            try
            {
                result = outcome.get(2 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            catch (ExecutionException e)
            {
                if (!(e.getCause() instanceof Preempted))
                    throw e;
                result = e.getCause();
                spinUntilSuccess(() -> {
                    Command c = command(n3, k, t);
                    assertTrue(c.status().compareTo(Status.Committed) >= 0, "T must be decided at 3: " + c.saveStatus());
                }, 2 * TIMEOUT_SECONDS);
            }

            Command c3 = command(n3, k, t);
            assertNotNull(c3);
            String state = "T=" + t + " D'=" + sync[0] + " D=" + sync[1] + " R=" + sync[2] + "; recovery outcome=" + result
                           + "; replica 3 T=" + c3.saveStatus() + " executeAt=" + c3.executeAt() + "; awaits of R=" + awaitsOfR.get();
            assertNotSame(ProgressToken.INVALIDATED, result, state);
            assertNotEquals(Status.Invalidated, c3.status(), state);
            assertTrue(c3.executeAt() == null || c3.executeAt().equals(t), state);
            // D' and D between them witness T on every key on which R omits it
            assertEquals(0, awaitsOfR.get(), state);
        }
    }

    private static TxnId syncPoint(Node node, Ranges ranges)
    {
        return node.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
    }
}
