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

package accord.test.impl.directed;

import java.util.Arrays;
import java.util.Set;

import org.junit.jupiter.api.Test;

import accord.impl.PrefixedIntHashKey;
import accord.local.Node.Id;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.ProtocolModel.PhaseState;
import accord.topology.Shard;
import accord.utils.SortedArrays.SortedArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the queries on {@link ProtocolModel}'s per-phase state, on which the directed burn test's steering
 * depends. Recall that a replica replies only once its request is delivered, so {@link PhaseState#ok} and
 * {@link PhaseState#failed} are subsets of {@link PhaseState#delivered}; and that dropped (or failed) requests are
 * never delivered, unless the phase resends the request.
 */
public class ProtocolModelTest
{
    static final TxnId TXN_ID = TxnId.fromValues(1, 100, new Id(1));
    static final Ballot BALLOT = Ballot.fromValues(1, 200, new Id(2));

    static Id id(int id)
    {
        return new Id(id);
    }

    static PhaseState recovery(int[] sent, int[] delivered, int[] dropped, int[] ok, int[] failed)
    {
        PhaseState state = new PhaseState(TXN_ID, BALLOT, Phase.BEGIN_RECOVERY);
        for (int i : sent) state.sent.add(id(i));
        for (int i : delivered) state.delivered.add(id(i));
        for (int i : dropped) state.dropped.add(id(i));
        for (int i : ok) state.ok.add(id(i));
        for (int i : failed) state.failed.add(id(i));
        return state;
    }

    static int[] ids(int ... ids)
    {
        return ids;
    }

    static Shard shard(int ... nodes)
    {
        Id[] ids = Arrays.stream(nodes).mapToObj(ProtocolModelTest::id).toArray(Id[]::new);
        SortedArrayList<Id> sorted = SortedArrayList.copyUnsorted(Arrays.asList(ids), Id[]::new);
        return Shard.create(PrefixedIntHashKey.range(0, 0, 100), sorted, Set.copyOf(sorted));
    }

    @Test
    public void resolvedOnlyOnceEveryRequestIsDeliveredOrDropped()
    {
        // a replica that is delivered and replies with a failure must not count twice (it once did, so that a round
        // with requests still in flight appeared resolved)
        assertFalse(recovery(ids(3, 4, 5), ids(3, 4), ids(), ids(3), ids(4)).isResolved());
        assertTrue(recovery(ids(3, 4, 5), ids(3, 4), ids(5), ids(3), ids(4)).isResolved());
        assertTrue(recovery(ids(3, 4, 5), ids(3), ids(4, 5), ids(), ids()).isResolved());
        // a resent request may be both delivered and dropped
        assertTrue(recovery(ids(3), ids(3), ids(3), ids(), ids()).isResolved());
        assertTrue(recovery(ids(), ids(), ids(), ids(), ids()).isResolved());
    }

    @Test
    public void allDropped()
    {
        assertFalse(recovery(ids(3, 4), ids(), ids(3), ids(), ids()).isAllDropped());
        assertTrue(recovery(ids(3, 4), ids(), ids(3, 4), ids(), ids()).isAllDropped());
        assertTrue(recovery(ids(), ids(), ids(), ids(), ids()).isAllDropped());
    }

    @Test
    public void awaitingRepliesCountsDeliveredReplicasWithoutReplies()
    {
        assertEquals(1, recovery(ids(3, 4, 5), ids(3, 4, 5), ids(), ids(3), ids(4)).awaitingReplies());
        assertEquals(0, recovery(ids(3, 4), ids(3, 4), ids(), ids(3), ids(4)).awaitingReplies());
        // a replica with both an ok and a failed reply (e.g. to a resent request) has replied only once
        assertEquals(1, recovery(ids(3, 4), ids(3, 4), ids(), ids(3), ids(3)).awaitingReplies());
    }

    @Test
    public void reachedCountsTheCoordinatorAndReplicasDeliveredWithoutFailure()
    {
        // the recovery coordinator (2) counts if a replica of the shard; dropped requests and failure replies do not,
        // nor do replicas of other shards
        PhaseState state = recovery(ids(3, 4, 5, 6, 9), ids(3, 4, 9), ids(5, 6), ids(), ids(4));
        assertEquals(2, state.reached(shard(1, 2, 3, 4, 5, 6)));
        assertEquals(1, state.reached(shard(1, 3, 4, 5, 6)));
        assertEquals(1, state.reached(shard(7, 8, 9)));

        // at ballot zero, the coordinator is the original coordinator (1)
        PhaseState original = new PhaseState(TXN_ID, Ballot.ZERO, Phase.PRE_ACCEPT);
        original.sent.add(id(3));
        original.delivered.add(id(3));
        assertEquals(id(1), original.coordinator());
        assertEquals(2, original.reached(shard(1, 2, 3)));
        assertEquals(1, original.reached(shard(2, 3)));
    }

    @Test
    public void perReplicaQueries()
    {
        PhaseState state = recovery(ids(3, 4, 5, 6), ids(3, 4), ids(5), ids(3), ids(4));
        assertFalse(state.isUndelivered(id(3)));
        assertFalse(state.isUndelivered(id(5)));
        assertTrue(state.isUndelivered(id(6)));

        assertFalse(state.isUnanswered(id(3)));
        assertFalse(state.isUnanswered(id(4)));
        assertFalse(state.isUnanswered(id(5)));
        assertTrue(state.isUnanswered(id(6)));

        assertTrue(state.isDeliveredWithoutFailure(id(3)));
        assertFalse(state.isDeliveredWithoutFailure(id(4)));
        assertFalse(state.isDeliveredWithoutFailure(id(5)));
        assertFalse(state.isDeliveredWithoutFailure(id(6)));
    }
}
