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
import accord.primitives.Txn;
import accord.primitives.TxnId;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A later sync point's rejection of T is discounted per participant of T, by the decided sync points between them that
 * witness T there; it must not require a witness on participants where the later sync point does not reject T.
 * <p>
 * Shards s1 and s2, both replicated by {1..5}, all in the fast-path electorate. T writes a key of each, and is
 * coordinated by 6, which replicates neither.
 * <ol>
 * <li>T takes the fast path, PreAccepted at {1..4}, but only 1 and 2 receive Stable/Apply (as in
 *     {@link SyncPointOmitsMinorityCommitTest}).</li>
 * <li>D, an RX over s1 only, is committed at {1,2,3} with T as a dependency, so 1 and 2 consider T decided on s1.</li>
 * <li>R, an RX over s1 and s2, has quorum {1,2,5}: it omits T on s1 (decided by D), but not on s2. It is Stable at 1
 *     and 2, and only Accepted at 5.</li>
 * <li>T is recovered by 3 with quorum {3,4,5}: 3 reports D, decided with T on s1; 5 reports R, accepted without T on
 *     s1 and with T on s2.</li>
 * </ol>
 * R's rejection on s1 is discounted by D, and R does not reject T on s2, so T must not be invalidated.
 */
public class SyncPointDiscountPerParticipantTest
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

    private static boolean permit(Id from, Id to, Message m, TxnId t, TxnId[] sync, int phase, Set<Id> committed, Set<Id> votedOnly)
    {
        if (!(m instanceof Request) || from.equals(to))
            return true;
        TxnId txnId = txnIdOf(m);
        if (txnId == null)
            return true;
        if (txnId.equals(t))
        {
            if (phase == 4) // recovery: only among {3,4,5}
                return (votedOnly.contains(from) || from.equals(id(5))) && (votedOnly.contains(to) || to.equals(id(5)));
            if ((committed.contains(to) || to.equals(id(6))) && (committed.contains(from) || from.equals(id(6))))
                return true;
            return phase == 1 && from.equals(id(6)) && votedOnly.contains(to) && m instanceof PreAccept;
        }
        if (txnId.equals(sync[0])) // D: among {1,2,3}, and freely once recovering
            return phase == 4 || ((committed.contains(to) || to.equals(id(3))) && (committed.contains(from) || from.equals(id(3))));
        if (txnId.equals(sync[1])) // R: among {1,2}; only PreAccept and Accept from 1 to 5; recovery of T may await it
        {
            if (committed.contains(to) && committed.contains(from))
                return true;
            if (phase == 4 && m instanceof RecoverAwait)
                return true;
            return from.equals(id(1)) && to.equals(id(5)) && (m instanceof PreAccept || m instanceof Accept);
        }
        return false;
    }

    @Test
    void recoveryDiscountsPerParticipant() throws Throwable
    {
        Range s1 = range(0, 1000), s2 = range(1000, 2000);
        Topology topology = topology(1, shard(s1, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)),
                                        shard(s2, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)),
                                        shard(range(2000, 3000), idList(1, 2, 6), idSet(1, 2, 6)));
        Keys keys = keys(150, 1150);
        RoutingKey k1 = keys.get(0).toUnseekable(), k2 = keys.get(1).toUnseekable();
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
            TxnId t = n6.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key, cardinality(keys));
            Txn txnT = writeTxn(keys);
            delayToFive.set(t);

            TxnId[] sync = new TxnId[2]; // D, R once allocated
            AtomicInteger phase = new AtomicInteger(1);
            AtomicBoolean acceptSent = new AtomicBoolean();
            AtomicInteger awaitsOfR = new AtomicInteger();
            ThreadLocal<Id> sender = new ThreadLocal<>(), receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> { sender.set(from); return true; },
                                            to -> { receiver.set(to); return true; },
                                            m -> {
                                                if (m instanceof Accept && t.equals(txnIdOf(m)))
                                                    acceptSent.set(true);
                                                if (m instanceof RecoverAwait && sync[1] != null && sync[1].equals(txnIdOf(m)))
                                                    awaitsOfR.incrementAndGet();
                                                return !permit(sender.get(), receiver.get(), m, t, sync, phase.get(), committed, votedOnly);
                                            });

            // 1. T: fast path, Stable/Apply only at 1 and 2
            getUninterruptibly(n6.coordinate(t, txnT), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            spinUntilSuccess(() -> {
                for (Id id : committed)
                {
                    for (RoutingKey key : new RoutingKey[] { k1, k2 })
                    {
                        Command c = command(cluster.get(id), key, t);
                        assertTrue(c.hasBeen(Status.Applied), id + ": " + c.saveStatus());
                        assertEquals(t, c.executeAt(), "T must be fast path committed at " + id);
                    }
                }
            }, TIMEOUT_SECONDS);
            for (Id id : votedOnly)
                assertEquals(Status.PreAccepted, command(cluster.get(id), k1, t).status());
            assertNull(command(cluster.get(5), k1, t));
            assertFalse(acceptSent.get(), "T must take the fast path");

            // 2. D over s1: committed at {1,2,3}, so 1 and 2 consider T decided on s1
            Ranges ranges1 = Ranges.of(s1);
            sync[0] = n1.nextTxnIdWithDefaultFlags(ranges1, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges1));
            phase.set(2);
            CoordinateSyncPoint.exclusive(n1, sync[0], ranges1).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Node node : cluster.nodes(1, 2, 3))
                {
                    Command c = command(node, k1, sync[0]);
                    assertTrue(c != null && c.hasBeen(Status.Committed), node.id() + ": " + (c == null ? null : c.saveStatus()));
                    assertTrue(c.partialDeps().contains(t), "D must depend on T: " + c.partialDeps());
                }
                for (Id id : committed)
                    assertTrue(cluster.get(id).unsafeForKey(k1).unsafeGetMaxDecidedRX().get(k1).excludeDecided(t), id + " must consider T decided by D");
            }, TIMEOUT_SECONDS);

            // 3. R over s1 and s2: quorum {1,2,5}; Stable at 1 and 2, Accepted at 5
            Ranges ranges = Ranges.of(s1, s2);
            sync[1] = n1.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            phase.set(3);
            CoordinateSyncPoint.exclusive(n1, sync[1], ranges).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Id id : committed)
                {
                    Command c = command(cluster.get(id), k1, sync[1]);
                    assertTrue(c != null && c.hasBeen(Status.Stable), id + ": " + (c == null ? null : c.saveStatus()));
                }
                for (RoutingKey key : new RoutingKey[] { k1, k2 })
                {
                    Command c = command(cluster.get(5), key, sync[1]);
                    assertTrue(c != null && c.hasBeen(Status.AcceptedMedium) && !c.hasBeen(Status.Committed), "5: " + (c == null ? null : c.saveStatus()));
                }
            }, TIMEOUT_SECONDS);
            Command r1 = command(n1, k1, sync[1]), r2 = command(n1, k2, sync[1]);
            assertFalse(r1.partialDeps().contains(t), "precondition: R must omit T on s1: " + r1.partialDeps());
            assertTrue(r2.partialDeps().contains(t), "precondition: R must witness T on s2: " + r2.partialDeps());

            // 4. recover T from 3 with quorum {3,4,5}
            assertFalse(delayed.isEmpty(), "T's PreAccept to 5 must be delayed");
            delayToFive.set(null);
            phase.set(4);
            FullRoute<?> route = (FullRoute<?>) command(n1, k1, t).route(); // as T's coordinator chose its home key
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
                    Command c = command(n3, k1, t);
                    assertTrue(c.status().compareTo(Status.Committed) >= 0, "T must be decided at 3: " + c.saveStatus());
                }, 2 * TIMEOUT_SECONDS);
            }

            Command c3 = command(n3, k1, t);
            assertNotNull(c3);
            String state = "T=" + t + " D=" + sync[0] + " R=" + sync[1] + "; recovery outcome=" + result
                           + "; replica 3 T=" + c3.saveStatus() + " executeAt=" + c3.executeAt() + "; awaits of R=" + awaitsOfR.get();
            assertNotSame(ProgressToken.INVALIDATED, result, state);
            assertNotEquals(Status.Invalidated, c3.status(), state);
            assertTrue(c3.executeAt() == null || c3.executeAt().equals(t), state);
            // R rejects T only on s1, where D discounts it, so there is nothing to wait for
            assertEquals(0, awaitsOfR.get(), state);
        }
    }
}
