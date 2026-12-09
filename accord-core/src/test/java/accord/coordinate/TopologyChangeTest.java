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
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.impl.TestAgent;
import accord.impl.mock.MockCluster;
import accord.local.Node;
import accord.local.Node.Id;
import accord.local.TimeService;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.async.AsyncChain;

import static accord.Utils.idList;
import static accord.Utils.shard;
import static accord.Utils.topology;
import static accord.Utils.writeTxn;
import static accord.impl.IntKey.keys;
import static accord.impl.IntKey.range;
import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Txn.Kind.Write;
import static accord.utils.async.AsyncChainUtils.getUninterruptibly;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * A shard that gains replicas must retain at least a minority quorum ({@code (rf+1)/2} of the new epoch's replicas)
 * from the previous epoch, else the new replicas can never bootstrap; see {@link accord.local.Bootstrap}. The new
 * epoch then never becomes quorum ready, so coordinators must contact the previous epoch indefinitely.
 */
public class TopologyChangeTest
{
    private static final Range RANGE = range(100, 200);
    private static final Keys KEYS = keys(150);

    @Test
    void replaceOne() throws Throwable
    {
        assertCompletes(idList(1, 2, 3), idList(2, 3, 4), 4);
    }

    @Test
    void addTwoToRf3() throws Throwable
    {
        assertCompletes(idList(1, 2, 3), idList(1, 2, 3, 4, 5), 4, 5);
    }

    /** the retained replicas are a minority quorum but not a slow quorum of the new epoch */
    @Test
    void doubleRf1() throws Throwable
    {
        assertCompletes(idList(1), idList(1, 2), 2);
    }

    /** the retained replicas are a minority quorum but not a slow quorum of the new epoch */
    @Test
    void doubleRf3() throws Throwable
    {
        assertCompletes(idList(1, 2, 3), idList(1, 2, 3, 4, 5, 6), 4, 5, 6);
    }

    /** a single retained replica, where two are required */
    @Test
    void replaceTwo() throws Throwable
    {
        assertCannotBootstrap(idList(1, 2, 3), idList(3, 4, 5), 4, 5);
    }

    /** a single retained replica, where two are required */
    @Test
    void tripleRf1() throws Throwable
    {
        assertCannotBootstrap(idList(1), idList(1, 2, 3), 2, 3);
    }

    private static void assertCompletes(SortedArrayList<Id> before, SortedArrayList<Id> after, int... joining) throws Throwable
    {
        Topology topology1 = topology(1, shard(RANGE, before));
        Topology topology2 = topology(2, shard(RANGE, after));
        try (MockCluster cluster = cluster(topology1, topology2))
        {
            coordinate(cluster.get(before.get(0).id));
            cluster.forEach(node -> node.topology().reportTopology(topology2));
            for (int id : joining)
            {
                getUninterruptibly(cluster.get(id).topology().await(2, null), 10, SECONDS);
                getUninterruptibly(readyToCoordinate(cluster.get(id), 2), 60, SECONDS);
            }

            Assertions.assertEquals(2, coordinate(cluster.get(joining[0])).epoch());
        }
    }

    private static void assertCannotBootstrap(SortedArrayList<Id> before, SortedArrayList<Id> after, int... joining) throws Throwable
    {
        Topology topology1 = topology(1, shard(RANGE, before));
        Topology topology2 = topology(2, shard(RANGE, after));
        try (MockCluster cluster = cluster(topology1, topology2))
        {
            coordinate(cluster.get(before.get(0).id));
            cluster.forEach(node -> node.topology().reportTopology(topology2));
            for (int id : joining)
                getUninterruptibly(cluster.get(id).topology().await(2, null), 10, SECONDS);

            // with short retry delays, a satisfiable bootstrap completes well within this window
            for (int id : joining)
                Assertions.assertThrows(TimeoutException.class, () -> getUninterruptibly(readyToCoordinate(cluster.get(id), 2), 10, SECONDS));

            for (Node node : cluster)
                Assertions.assertFalse(node.topology().active().get(2).quorumReady().contains(RANGE), () -> node.id() + " considers epoch 2 quorum ready");
        }
    }

    private static MockCluster cluster(Topology topology1, Topology topology2)
    {
        int nodes = Math.max(maxId(topology1), maxId(topology2));
        return MockCluster.builder()
                          .nodes(nodes)
                          .topology(topology1)
                          .setFetchTopology(epoch -> epoch == 2 ? topology2 : null)
                          .agent(FastRetryAgent::new)
                          .build();
    }

    private static int maxId(Topology topology)
    {
        SortedArrayList<Id> nodes = topology.nodes();
        return nodes.get(nodes.size() - 1).id;
    }

    private static AsyncChain<Void> readyToCoordinate(Node node, long epoch)
    {
        return node.topology().active().epochReady(epoch).coordinate.chain();
    }

    private static TxnId coordinate(Node node) throws Throwable
    {
        TxnId txnId = node.nextTxnIdWithDefaultFlags(KEYS, Write, Key);
        getUninterruptibly(node.coordinate(txnId, writeTxn(KEYS)), 60, SECONDS);
        return txnId;
    }

    // the default one minute retries would dominate the satisfiable cases
    private static class FastRetryAgent extends TestAgent
    {
        FastRetryAgent(TimeService clock)
        {
            super(clock);
        }

        @Override
        public long retrySyncPointDelay(Node node, int attempt, TimeUnit units)
        {
            return units.convert(1L, SECONDS);
        }

        @Override
        public long retryDurabilityDelay(Node node, int attempt, TimeUnit units)
        {
            return units.convert(1L, SECONDS);
        }
    }
}
