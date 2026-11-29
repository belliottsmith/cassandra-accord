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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

import accord.api.ProtocolModifiers.Faults;
import accord.api.RoutingKey;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Node;
import accord.primitives.Routables;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topology;

/**
 * Checks the result of each max conflict query ({@code CoordinateMaxConflict}, e.g. of a bootstrap) against the
 * replicas' state when it began: for each epoch the query must cover (from the epoch it queried to the newest epoch
 * any reply reported, as the protocol then queries each epoch in between), and each of the scenario's keys in its
 * scope, some quorum of that epoch's replicas of the key may have agreed any value that all its members hold; the
 * largest such value is the quorum-th largest of the replicas' max conflicts (counting only replicas that know the
 * epoch, as only they can have taken part in that epoch's quorums). The result must be at least that, else the
 * query missed a conflict that may have been agreed before it began (e.g. {@code max-conflict-ignores-newer-epoch}).
 * Values are compared epoch-major, as the result is a TxnId bound.
 */
class MaxConflictOracle implements Oracle, Faults.MaxConflictListener
{
    static class Violation extends AssertionError
    {
        Violation(String message)
        {
            super(message);
        }
    }

    final Map<Node.Id, Node> nodes;
    final List<RoutingKey> keys;
    final Supplier<Collection<Topology>> topologies;
    final java.util.function.LongSupplier now;

    /** a query of one of the scenario's keys: when it began, its snapshot, and the replicas whose replies it counted */
    static class Query
    {
        final long startedAt, epoch;
        final Map<RoutingKey, TreeMap<Long, Timestamp>> snapshot;
        final java.util.Set<Node.Id> answered = new java.util.TreeSet<>();
        boolean decided;

        Query(long startedAt, long epoch, Map<RoutingKey, TreeMap<Long, Timestamp>> snapshot)
        {
            this.startedAt = startedAt;
            this.epoch = epoch;
            this.snapshot = snapshot;
        }
    }
    /** (diagnostics) the queries of the scenario's keys, in the order they began */
    final List<Query> queries = new ArrayList<>();
    private final List<String> violations = new ArrayList<>();
    int checked;
    /** diagnostics: each query's snapshot and result */
    final List<String> log = new ArrayList<>();

    MaxConflictOracle(Map<Node.Id, Node> nodes, List<RoutingKey> keys, Supplier<Collection<Topology>> topologies, java.util.function.LongSupplier now)
    {
        this.now = now;
        this.nodes = nodes;
        this.keys = keys;
        this.topologies = topologies;
    }

    void start()
    {
        Faults.onMaxConflict = this;
    }

    void stop()
    {
        if (Faults.onMaxConflict == this)
            Faults.onMaxConflict = null;
    }

    /** for each key of the scope, and each epoch from the queried one on, the largest value a quorum may have agreed */
    @Override
    public Object onStart(Node node, Routables<?> scope, long epoch)
    {
        Map<RoutingKey, TreeMap<Long, Timestamp>> snapshot = new HashMap<>();
        for (RoutingKey key : keys)
        {
            if (!scope.contains(key))
                continue;
            TreeMap<Long, Timestamp> byEpoch = new TreeMap<>();
            for (Topology topology : topologies.get())
            {
                if (topology.epoch() < epoch)
                    continue;
                Shard shard = topology.forKey(key);
                List<Timestamp> values = new ArrayList<>();
                for (Node.Id id : shard.nodes)
                {
                    Node replica = nodes.get(id);
                    if (replica != null && replica.topology().epoch() >= topology.epoch())
                        values.add(maxConflict(replica, key));
                }
                if (values.size() < shard.slowQuorumSize)
                    continue;
                values.sort((a, b) -> b.compareTo(a));
                byEpoch.put(topology.epoch(), values.get(shard.slowQuorumSize - 1));
            }
            snapshot.put(key, byEpoch);
        }
        Query query = new Query(now.getAsLong(), epoch, snapshot);
        if (!snapshot.isEmpty())
            queries.add(query);
        return query;
    }

    @Override
    public void onReply(Object token, Node.Id from, Timestamp maxConflict)
    {
        Query query = (Query) token;
        if (!query.decided)
            query.answered.add(from);
    }

    @Override
    public void onResult(Object token, Timestamp result, long latestEpochReported)
    {
        Query query = (Query) token;
        query.decided = true;
        Map<RoutingKey, TreeMap<Long, Timestamp>> snapshot = query.snapshot;
        if (!snapshot.isEmpty())
            log.add(snapshot + " -> " + result + " (reported epoch " + latestEpochReported + ')');
        for (Map.Entry<RoutingKey, TreeMap<Long, Timestamp>> e : snapshot.entrySet())
        {
            for (Map.Entry<Long, Timestamp> v : e.getValue().headMap(latestEpochReported, true).entrySet())
            {
                ++checked;
                if (result.compareTo(v.getValue()) < 0)
                    violations.add("max conflict query of " + e.getKey() + " returned " + result + ", below " + v.getValue()
                                   + ", which a quorum of epoch " + v.getKey() + " may have agreed before it began"
                                   + " (replies reported epoch " + latestEpochReported + ')');
            }
        }
    }

    private static Timestamp maxConflict(Node node, RoutingKey key)
    {
        Timestamp max = Timestamp.NONE;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            if (!store.unsafeGetRangesForEpoch().all().contains(key))
                continue;
            Timestamp v = store.maxConflict(TxnId.NONE, RoutingKeys.of(key));
            if (v != null && v.compareTo(max) > 0)
                max = v;
        }
        return max;
    }

    @Override
    public void check()
    {
        if (!violations.isEmpty())
            throw new Violation(violations.get(0) + (violations.size() > 1 ? " (and " + (violations.size() - 1) + " more)" : ""));
    }
}
