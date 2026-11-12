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

package accord.messages;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.Data;
import accord.api.Read;
import accord.impl.IntKey;
import accord.impl.TopologyFactory;
import accord.impl.mock.MockCluster.Clock;
import accord.impl.mock.MockStore;
import accord.impl.mock.Network;
import accord.impl.mock.RecordingMessageSink;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.SafeCommandStore;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Participants;
import accord.primitives.PartialTxn;
import accord.primitives.Ranges;
import accord.primitives.Seekable;
import accord.primitives.Seekables;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;

import static accord.Utils.createNode;
import static accord.Utils.id;
import static accord.Utils.spinUntilSuccess;
import static accord.impl.IntKey.routing;

/**
 * A replica must read the keys it executes, whatever slice of the transaction the read request carries.
 *
 * A StableFastPath StableThenRead carries only the part of the transaction on ranges the recipient newly owns
 * (Commit.Kind.withTxn = HasNewlyOwnedTxnRanges), because a replica that already owned the rest pre-accepted that part
 * itself. ReadData.read (and unsafeToExecute) once used the message's partialTxn in preference to the command's own, so
 * a replica that owned key 10 all along and newly owns (10,100] read only the key in (10,100] and replied ReadOk
 * without key 10, which the coordinator takes as the replica's read of its whole shard (found by the directed burn test
 * in a run with an epoch change: a recovery coordinator's backlog execution read from such a replica and computed its
 * write from no value for the key).
 *
 * Here node 1 owns both keys of T (10 and 11, in one command store), pre-accepts T, then receives a StableFastPath
 * StableThenRead whose partialTxn is T's slice on (10,100] only. Regression test for ReadData.definition.
 */
public class StableFastPathReadSliceTest
{
    private static final Id ID1 = id(1), ID2 = id(2), ID3 = id(3);
    private static final List<Id> IDS = List.of(ID1, ID2, ID3);
    private static final Topology TOPOLOGY = TopologyFactory.toTopology(IDS, 3, IntKey.range(0, 100), IntKey.range(100, 200));
    private static final Ranges FULL_RANGE = Ranges.single(IntKey.range(routing(Integer.MIN_VALUE), routing(Integer.MAX_VALUE)));
    // as if node 1 newly owned (10,100] in T's execution epoch: both keys are in one command store
    private static final Ranges PREVIOUSLY_OWNED = Ranges.of(IntKey.range(0, 10)), NEWLY_OWNED = Ranges.of(IntKey.range(10, 100));
    private static final ReplyContext REPLY_CONTEXT = Network.replyCtxFor(0);

    /** a MockStore read that records the keys it is asked to read */
    private static Read recordingRead(Seekables<?, ?> keys, Set<Object> readKeys)
    {
        return new Read()
        {
            @Override public Seekables<?, ?> keys() { return keys; }

            @Override
            public AsyncChain<Data> read(SafeCommandStore safeStore, Seekable key, Timestamp executeAt)
            {
                if (key != null)
                    readKeys.add(key);
                return AsyncChains.success(MockStore.DATA);
            }

            @Override public Read slice(Ranges ranges) { return recordingRead(keys.overlapping(ranges), readKeys); }
            @Override public Read intersecting(Participants<?> participants) { return recordingRead(keys.overlapping(participants), readKeys); }
            @Override public Read merge(Read other) { return recordingRead(((Seekables) keys).with(other.keys()), readKeys); }
        };
    }

    /**
     * Node 1 pre-accepts T's part on {@code preaccept}, optionally (if {@code stableFirst}) is then sent a
     * StableWithTxnAndDeps carrying that part only, and finally a StableFastPath StableThenRead carrying T's part on
     * (10,100] only. Returns node 1's read reply, having checked that a
     * ReadOk covers both keys.
     */
    private static Object run(Ranges preaccept, boolean stableFirst)
    {
        RecordingMessageSink sink = new RecordingMessageSink(ID1, Network.BLACK_HOLE);
        Clock clock = new Clock(100);
        Node node = createNode(ID1, TOPOLOGY, sink, clock);
        try
        {
            IntKey.Raw owned = IntKey.key(10), newlyOwned = IntKey.key(11);
            Keys keys = Keys.of(owned, newlyOwned);
            Set<Object> readKeys = ConcurrentHashMap.newKeySet();
            Txn txn = new Txn.InMemory(keys, recordingRead(keys, readKeys), MockStore.QUERY, MockStore.update(keys));
            FullRoute<?> route = keys.toRoute(owned.toUnseekable());
            TxnId txnId = clock.idForNode(1, ID2);

            PreAccept.SerializerSupport.create(txnId, route.overlapping(preaccept), 1, 1, 1, txn.slice(preaccept, true), null, false, route)
                                       .process(node, ID2, REPLY_CONTEXT);
            if (stableFirst)
                Commit.SerializerSupport.create(txnId, route.overlapping(preaccept), 1, 1, Commit.Kind.StableWithTxnAndDeps, Ballot.ZERO, txnId,
                                                txn.slice(preaccept, true), Deps.NONE.intersecting(route), route)
                                        .process(node, ID2, REPLY_CONTEXT);

            // the coordinator's StableFastPath slice for a replica that newly owns (10,100]: T's part on (10,100] only
            Assertions.assertSame(node.unsafeForKey(owned.toUnseekable()), node.unsafeForKey(newlyOwned.toUnseekable()));
            PartialTxn slice = txn.intersecting(NEWLY_OWNED, true);
            Assertions.assertEquals(Keys.of(newlyOwned), slice.keys());
            StableThenRead.SerializerSupport.create(txnId, route.overlapping(FULL_RANGE), Commit.Kind.StableFastPath, 1, txnId,
                                                    slice, Deps.NONE.intersecting(route), route)
                                            .process(node, ID2, REPLY_CONTEXT);

            AtomicReference<Object> reply = new AtomicReference<>();
            spinUntilSuccess(() -> {
                synchronized (sink.responses)
                {
                    for (RecordingMessageSink.Envelope<?> e : sink.responses)
                        if (e.payload instanceof ReadData.ReadReply) reply.set(e.payload);
                }
                Assertions.assertNotNull(reply.get(), "no read reply");
            }, 10);
            // never a ReadOk that lacks a key this replica executes
            if (reply.get() instanceof ReadData.ReadOk)
            {
                Assertions.assertNull(((ReadData.ReadOk) reply.get()).unavailable, "replica reported keys unavailable: " + reply.get());
                Assertions.assertEquals(Set.of(owned, newlyOwned), readKeys, "replica must read every key it executes");
            }
            return reply.get();
        }
        finally
        {
            node.shutdown();
        }
    }

    @Test
    void readsExecutedKeysMissingFromMessageSlice()
    {
        Object reply = run(FULL_RANGE, false);
        Assertions.assertTrue(reply instanceof ReadData.ReadOk, "Unexpected reply " + reply);
    }

    /**
     * The command's own definition lacks the slice's keys (a state a replica does not reach through PreAccept, probed
     * here to cover a read definition that prefers the command's own): the replica must not reply ReadOk without them
     * (it replies InsufficientAndWaiting).
     */
    @Test
    void readsSliceKeysMissingFromCommandDefinition()
    {
        run(PREVIOUSLY_OWNED, false);
    }

    /** as above, but the command is already Stable when the slice arrives (so the commit does not merge it) */
    @Test
    void readsSliceKeysMissingFromStableCommandDefinition()
    {
        run(PREVIOUSLY_OWNED, true);
    }
}
