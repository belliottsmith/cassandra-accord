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
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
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
import accord.local.MaxDecidedRX.DecidedRX;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.AbstractRequest;
import accord.messages.BeginRecovery;
import accord.messages.Callback;
import accord.messages.Message;
import accord.messages.PreAccept;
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
 * A later sync point that did not witness a transaction is evidence it did not take the fast path only if no sync
 * point between them is decided with it as a dependency, as the later sync point may have omitted it for this reason
 * (see {@code MaxDecidedRX}). Recovery must discount such a rejection, and only then.
 * <p>
 * One shard, replicas {1..5}, all in the fast-path electorate: simple fast quorum 4, slow/recovery quorum 3. Node 6
 * replicates an unrelated range only, and coordinates T.
 * <ol>
 * <li>T (single-key write) is coordinated by 6: only 3 and 4 receive its PreAccept (and vote fast). T has not taken
 *     the fast path, but recovery cannot know this from a quorum of {3,4,5}.</li>
 * <li>RX1 is coordinated by 1 among {1,2,3,4}, so depends on T. Either it is decided and durable, or it is only
 *     Accepted at 1 and 3.</li>
 * <li>RX2 is coordinated by 1 with quorum {1,2,5}. If RX1 is decided, 1 and 2 omit T as RX1 decided it; otherwise
 *     none of them has witnessed T. Either way, RX2 is decided without T.</li>
 * <li>T is recovered by 3 with quorum {3,4,5}: 5 reports RX2 as a later sync point that did not witness T.
 *     <ul>
 *     <li>If RX1 is decided, some replica in the quorum knows it, and RX2 follows T through RX1: recovery must not
 *         treat RX2 as a rejection, and may propose T. (Invalidating T is also safe here, as T did not take the
 *         fast path; {@link SyncPointOmitsMinorityCommitTest} covers a T that did.)</li>
 *     <li>If RX1 is only Accepted, it may yet be invalidated, in which case RX2 does not follow T: recovery must
 *         treat RX2 as a rejection.</li>
 *     </ul></li>
 * </ol>
 */
public class RecoverDiscountsSyncPointAfterDecidedWitnessTest
{
    private static final int TIMEOUT_SECONDS = 10;
    private static final Set<Id> T_VOTERS = Set.of(id(3), id(4));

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

    /**
     * Which requests are delivered in each phase (self-addressed requests always are).
     */
    private static boolean permit(Id from, Id to, Message m, TxnId t, TxnId[] rx, int phase, boolean rx1Decided)
    {
        if (!(m instanceof Request) || from.equals(to))
            return true;
        TxnId txnId = txnIdOf(m);
        if (txnId == null)
            return true;
        if (txnId.equals(t))
        {
            if (phase == 4) // recovery: only among {3,4,5}
                return !from.equals(id(1)) && !from.equals(id(2)) && !from.equals(id(6)) && !to.equals(id(1)) && !to.equals(id(2)) && !to.equals(id(6));
            return phase == 1 && from.equals(id(6)) && T_VOTERS.contains(to) && m instanceof PreAccept;
        }
        if (phase == 4) // recovery of T may await the decision of RX1 and RX2, which may propagate freely
            return true;
        if (txnId.equals(rx[0]))
        {
            // RX1: decided among {1,2,3,4}; or PreAccepted among {1,2,3,4} and Accepted only at 1 and 3
            if (from.equals(id(5)) || to.equals(id(5)))
                return false;
            return rx1Decided || m instanceof PreAccept || (to.equals(id(3)) && m instanceof accord.messages.Accept);
        }
        if (txnId.equals(rx[1])) // RX2: only among {1,2,5}
            return !T_VOTERS.contains(from) && !T_VOTERS.contains(to);
        return false;
    }

    @Test
    void discountsLaterSyncPointAfterDecidedWitness() throws Throwable
    {
        Outcome outcome = recover(true);
        // RX1 is decided with T as a dependency and RX2 follows RX1, so RX2 is not evidence against T's fast path
        assertNotSame(ProgressToken.INVALIDATED, outcome.result, outcome.state);
        assertNotEquals(Status.Invalidated, outcome.t3.status(), outcome.state);
        assertEquals(outcome.t, outcome.t3.executeAt(), outcome.state);
    }

    @Test
    void doesNotDiscountLaterSyncPointAfterUndecidedWitness() throws Throwable
    {
        Outcome outcome = recover(false);
        // RX1 was proposed with T as a dependency but is not known to be decided, so may be invalidated
        assertEquals(Status.Invalidated, outcome.t3.status(), outcome.state);
    }

    static class Outcome
    {
        final TxnId t;
        final Object result;
        final Command t3;
        final String state;

        Outcome(TxnId t, Object result, Command t3, String state)
        {
            this.t = t;
            this.result = result;
            this.t3 = t3;
            this.state = state;
        }
    }

    private Outcome recover(boolean rx1Decided) throws Throwable
    {
        Range range = range(0, 1000);
        Topology topology = topology(1, shard(range, idList(1, 2, 3, 4, 5), idSet(1, 2, 3, 4, 5)),
                                        shard(range(1000, 2000), idList(1, 2, 6), idSet(1, 2, 6)));
        Keys keys = keys(150);
        RoutingKey key = keys.get(0).toUnseekable();

        // T's PreAccepts to 1, 2 and 5 are delayed indefinitely, so that T's coordinator neither completes nor gives up
        AtomicReference<TxnId> delayT = new AtomicReference<>();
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
                if (T_VOTERS.contains(to) || !(request instanceof PreAccept) || !((PreAccept) request).txnId.equals(delayT.get()))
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
            Ranges ranges = Ranges.of(range);
            TxnId t = n6.nextTxnIdWithDefaultFlags(keys, Txn.Kind.Write, Key, cardinality(keys));
            Txn txnT = writeTxn(keys);
            delayT.set(t);

            TxnId[] rx = new TxnId[2];
            AtomicInteger phase = new AtomicInteger(1);
            Map<Id, BeginRecovery.RecoverOk> recoverOks = new ConcurrentSkipListMap<>();
            ThreadLocal<Id> sender = new ThreadLocal<>(), receiver = new ThreadLocal<>();
            cluster.networkFilter.addFilter(from -> { sender.set(from); return true; },
                                            to -> { receiver.set(to); return true; },
                                            m -> {
                                                if (m instanceof BeginRecovery.RecoverOk && t.equals(((BeginRecovery.RecoverOk) m).txnId) && receiver.get().equals(id(3)))
                                                    recoverOks.put(sender.get(), (BeginRecovery.RecoverOk) m);
                                                return !permit(sender.get(), receiver.get(), m, t, rx, phase.get(), rx1Decided);
                                            });

            // 1. T: PreAccepted only at 3 and 4, both voting for its fast path
            n6.coordinate(t, txnT).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Id id : T_VOTERS)
                {
                    Command c = command(cluster.get(id), key, t);
                    assertNotNull(c, id + " has no T");
                    assertEquals(Status.PreAccepted, c.status(), id + ": " + c.saveStatus());
                    assertEquals(t, c.executeAt(), id + " must vote for T's fast path");
                }
            }, TIMEOUT_SECONDS);
            for (int id : new int[] { 1, 2, 5 })
                assertNull(command(cluster.get(id), key, t), id + " must not witness T");

            // 2. RX1, depending on T: decided and durable, or Accepted only at 1 and 3
            rx[0] = n1.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            phase.set(2);
            CoordinateSyncPoint.exclusive(n1, rx[0], ranges).begin((s, f) -> {});
            spinUntilSuccess(() -> {
                for (Id id : idList(1, 3))
                {
                    Command c = command(cluster.get(id), key, rx[0]);
                    assertNotNull(c, id + " has no RX1");
                    assertTrue(c.hasBeen(rx1Decided ? Status.Stable : Status.AcceptedMedium), id + ": " + c.saveStatus());
                    assertTrue(c.partialDeps() != null && c.partialDeps().contains(t), "RX1 must depend on T at " + id + ": " + c.partialDeps());
                    if (rx1Decided)
                        assertTrue(c.durability().isDurablyCommitted(), "RX1 must be durably committed at " + id + ": " + c.durability());
                }
            }, TIMEOUT_SECONDS);
            DecidedRX decided = n1.unsafeForKey(key).unsafeGetMaxDecidedRX().get(key);
            assertEquals(rx1Decided, decided.any.equals(rx[0]), "1 must record RX1 as decided iff it is durably committed: " + decided);

            // 3. RX2 with quorum {1,2,5}, none of which has witnessed T
            rx[1] = n1.nextTxnIdWithDefaultFlags(ranges, Txn.Kind.ExclusiveSyncPoint, Domain.Range, cardinality(ranges));
            phase.set(3);
            SyncPoint second = getUninterruptibly(CoordinateSyncPoint.exclusive(n1, rx[1], ranges), TIMEOUT_SECONDS, TimeUnit.SECONDS);
            // if RX1 is durably decided, 1 omits T from RX2 as RX1 decided it; otherwise 1 has not witnessed T
            assertFalse(second.waitFor.contains(t), "RX2 must not witness T: " + second.waitFor);
            assertTrue(second.waitFor.contains(rx[0]), "RX2 must depend on RX1: " + second.waitFor);
            spinUntilSuccess(() -> {
                Command c = command(cluster.get(5), key, rx[1]);
                assertNotNull(c, "5 has no RX2");
                assertTrue(c.hasBeen(Status.Stable), "5: " + c.saveStatus());
            }, TIMEOUT_SECONDS);

            // 4. recover T from 3 with quorum {3,4,5}
            phase.set(4);
            FullRoute<?> route = n3.computeRoute(t, txnT.keys());
            CompletableFuture<Object> future = new CompletableFuture<>();
            Recover.recover(n3, t, txnT, route, false, (o, f) -> {
                if (f != null) future.completeExceptionally(f);
                else future.complete(o);
            });
            Object result;
            try
            {
                result = future.get(2 * TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            catch (ExecutionException e)
            {
                // another replica's progress log may preempt our recovery with its own, which uses the same quorum
                if (!(e.getCause() instanceof Preempted))
                    throw e;
                result = e.getCause();
            }
            spinUntilSuccess(() -> {
                Command c = command(n3, key, t);
                assertTrue(c.status().compareTo(Status.Committed) >= 0, "T must be decided at 3: " + c.saveStatus());
            }, 2 * TIMEOUT_SECONDS);

            Command t3 = command(n3, key, t);
            String state = "T=" + t + " RX1=" + rx[0] + " RX2=" + rx[1] + "; RX2 deps=" + second.waitFor
                           + "; recovery outcome=" + result + "; replica 3 T=" + t3.saveStatus() + " executeAt=" + t3.executeAt()
                           + "; RecoverOk replies:";
            for (Map.Entry<Id, BeginRecovery.RecoverOk> e : recoverOks.entrySet())
                state += " " + e.getKey() + "{simpleWait=" + e.getValue().simpleWait + ",simpleNoWait=" + e.getValue().simpleNoWait + ",supersedingRejects=" + e.getValue().supersedingRejects + '}';
            return new Outcome(t, result, t3, state);
        }
    }
}
