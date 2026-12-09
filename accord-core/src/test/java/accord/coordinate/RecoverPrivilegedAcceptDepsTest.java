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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.ProtocolModifiers;
import accord.api.ProtocolModifiers.MediumPath;
import accord.api.RoutingKey;
import accord.impl.mock.MockCluster;
import accord.local.Command;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.AbstractRequest;
import accord.messages.Accept;
import accord.messages.BeginRecovery;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Status;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Topology;
import accord.utils.IsolatedJvmTest;
import accord.utils.TinyEnumSet;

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
import static accord.primitives.Txn.Kind.Write;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.primitives.TxnId.FastPath.Unoptimised;

/**
 * A commit at txnId after an Accept round must not let the Accept replies' dependencies count as witnessed (the
 * paper's medium path: Commit(b, id, t0, dep, D+) with D+ the AcceptOK deps, osdi26 alg_normal_exec "medium-path-commit";
 * recovery's S, W and WP sets read only dep, alg_recovery "let S"). With a privileged coordinator (with deps) the
 * fast quorum is smaller than an unoptimised one, and recovery's safety relies on this split: quorum intersection
 * alone no longer stops a recovery of an earlier conflicting transaction from committing it at its txnId.
 *
 * Shard [100,200): replicas {1..7}, fast-path electorate {1,3,4,5,6,7} (2 is not an elector); recovery quorum 4,
 * simple fast quorum 5, PrivilegedCoordinatorWithDeps fast quorum 4. Node 8 replicates an unrelated range only.
 *
 * 1. W (Unoptimised, coordinated by 8, not a replica) PreAccepts at 4 and 6 only (both vote txnId, deps {});
 *    8 then stops.
 * 2. R > W (PrivilegedCoordinatorWithDeps, coordinated by replica 1) PreAccepts at 3, 5, 7: all vote
 *    txnId with deps {}; with its own vote 1 has its fast quorum {1,3,5,7} and commits R Stable locally at txnId
 *    with deps {}, i.e. R executes at 1 without W. Its Commits are lost.
 * 3. 7 recovers R with quorum {2,3,5,7} (none knows W), cannot rule out the fast path and proposes txnId with deps {}.
 *    The Accept quorum is {4,5,6,7}: 4 and 6 reply AcceptOK with deps {W}. 7 commits R at txnId.
 * 4. 6 recovers W with quorum {2,3,4,6}: 4, 6 voted txnId, 3 votes later, 2 is no elector, so W's fast path cannot
 *    be ruled out. R is committed with a later executeAt at every replica in the quorum: it must count as a superseding
 *    reject for W (R did not witness W when it decided, as node 1's commit shows), so W must be invalidated, or at least
 *    not commit before R.
 *
 * The T0 medium path is not permitted. If R's commit merges the AcceptOK deps into its stable deps (as a transaction
 * without the medium path did), every replica but 1
 * records R as having witnessed W, recovery finds no reject and commits W at its txnId &lt; R's executeAt, while node 1
 * executed R without W: a strict serialisability violation in a run with only message loss and coordinator stalls.
 */
@IsolatedJvmTest
public class RecoverPrivilegedAcceptDepsTest
{
    static
    {
        // the T0 medium path is not permitted
        ProtocolModifiers.Configure.setPermittedMediumPaths(TinyEnumSet.of(MediumPath.FAST_QUORUM));
    }

    private static Command command(Node node, RoutingKey key, TxnId txnId)
    {
        CommandStore store = node.unsafeForKey(key);
        if (!inMemory(store).hasCommand(txnId))
            return null;
        return inMemory(store).command(txnId).value();
    }

    private static TxnId txnIdOf(Message m)
    {
        return m instanceof AbstractRequest ? ((AbstractRequest<?, ?>) m).txnId : null;
    }

    private static CompletableFuture<Object> recover(Node node, TxnId txnId, Txn txn) throws Exception
    {
        FullRoute<?> route = node.computeRoute(txnId, txn.keys());
        CompletableFuture<Object> outcome = new CompletableFuture<>();
        Recover.recover(node, txnId, txn, route, false, (o, f) -> {
            if (f != null) outcome.completeExceptionally(f);
            else outcome.complete(o);
        });
        return outcome;
    }

    @Test
    void acceptRoundDepsOfPrivilegedCommitAtTxnIdDoNotWitness() throws Throwable
    {
        Keys keys = keys(150);
        RoutingKey key = keys.get(0).toUnseekable();
        Range range = range(100, 200);
        Topology topology = topology(1, shard(range, idList(1, 2, 3, 4, 5, 6, 7), idSet(1, 3, 4, 5, 6, 7)),
                                        shard(range(200, 300), idList(1, 2, 8), idSet(1, 2, 8)));
        Id n1 = id(1), n6 = id(6), n7 = id(7), n8 = id(8);
        Set<Id> wVoters = Set.of(id(4), id(6)), rVoters = Set.of(id(3), id(5), id(7));
        Set<Id> rRecoveryQuorum = Set.of(id(2), id(3), id(5), id(7)), wRecoveryQuorum = Set.of(id(2), id(3), id(4), id(6));
        Set<Id> rAcceptQuorum = Set.of(id(4), id(5), id(6), id(7));

        try (MockCluster cluster = MockCluster.builder().nodes(8).topology(topology).build())
        {
            for (Node node : cluster)
                node.durability().stop();

            Node coordW = cluster.get(n8), coordR = cluster.get(n1), recoverR = cluster.get(n7), recoverW = cluster.get(n6);
            Txn txnW = writeTxn(keys), txnR = writeTxn(keys);
            TxnId w = coordW.nextTxnIdWithDefaultFlags(keys, Write, Key);
            Thread.sleep(5);
            TxnId r = coordR.nextTxnId(txnR, PrivilegedCoordinatorWithDeps);
            Assertions.assertEquals(Unoptimised, w.fastPath());
            Assertions.assertEquals(PrivilegedCoordinatorWithDeps, r.fastPath());
            Assertions.assertTrue(w.compareTo(r) < 0);
            Assertions.assertEquals(4, topology.forKey(key).fastQuorumSize(PrivilegedCoordinatorWithDeps));

            // only the scripted requests about W and R are delivered (no progress-log recovery, no stalled coordinator
            // resuming); replies are never filtered
            AtomicInteger phase = new AtomicInteger(1);
            // W: from 8 only its PreAccepts to 4 and 6; from 6 (phase 4) BeginRecovery to {2,3,4,6}, other requests to
            // all but 1; nothing about W from anyone else
            cluster.networkFilter.addFilter(from -> !from.equals(n8) && !from.equals(n6), to -> true, m -> w.equals(txnIdOf(m)));
            cluster.networkFilter.addFilter(from -> from.equals(n8), to -> true, m -> w.equals(txnIdOf(m)) && !(m instanceof PreAccept));
            cluster.networkFilter.addFilter(from -> from.equals(n8), to -> !wVoters.contains(to), m -> w.equals(txnIdOf(m)));
            cluster.networkFilter.addFilter(from -> from.equals(n6), to -> true, m -> w.equals(txnIdOf(m)) && phase.get() < 4);
            cluster.networkFilter.addFilter(from -> from.equals(n6), to -> !wRecoveryQuorum.contains(to), m -> w.equals(txnIdOf(m)) && m instanceof BeginRecovery);
            cluster.networkFilter.addFilter(from -> from.equals(n6), to -> to.equals(n1), m -> w.equals(txnIdOf(m)));

            // R: from 1 only its PreAccepts to 3, 5, 7 (and messages to itself); from 7 (phase >= 3) BeginRecovery to
            // {2,3,5,7} and Accept to {4,5,6,7}, other requests to all but 1; nothing about R from anyone else
            cluster.networkFilter.addFilter(from -> !from.equals(n1) && !from.equals(n7), to -> true, m -> r.equals(txnIdOf(m)));
            cluster.networkFilter.addFilter(from -> from.equals(n1), to -> !to.equals(n1), m -> r.equals(txnIdOf(m)) && !(m instanceof PreAccept));
            cluster.networkFilter.addFilter(from -> from.equals(n1), to -> !to.equals(n1) && !rVoters.contains(to), m -> r.equals(txnIdOf(m)));
            cluster.networkFilter.addFilter(from -> from.equals(n7), to -> true, m -> r.equals(txnIdOf(m)) && phase.get() < 3);
            cluster.networkFilter.addFilter(from -> from.equals(n7), to -> !rRecoveryQuorum.contains(to), m -> r.equals(txnIdOf(m)) && m instanceof BeginRecovery);
            cluster.networkFilter.addFilter(from -> from.equals(n7), to -> !rAcceptQuorum.contains(to), m -> r.equals(txnIdOf(m)) && m instanceof Accept);
            cluster.networkFilter.addFilter(from -> from.equals(n7), to -> to.equals(n1), m -> r.equals(txnIdOf(m)));

            // phase 1: W PreAccepts at 4 and 6
            coordW.coordinate(w, txnW).begin((res, f) -> {});
            spinUntilSuccess(() -> {
                for (Id v : wVoters)
                {
                    Command c = command(cluster.get(v), key, w);
                    Assertions.assertNotNull(c, "replica " + v + " has no W");
                    Assertions.assertEquals(Status.PreAccepted, c.status());
                    Assertions.assertEquals(w, c.executeAt(), "replica " + v + " did not vote W's txnId");
                }
            }, 10);

            // phase 2: R's privileged fast path at 1
            phase.set(2);
            coordR.coordinate(r, txnR).begin((res, f) -> {});
            spinUntilSuccess(() -> {
                Command c1 = command(coordR, key, r);
                Assertions.assertNotNull(c1);
                Assertions.assertTrue(c1.hasBeen(Status.Stable), "replica 1 R=" + c1.saveStatus());
                Assertions.assertEquals(r, c1.executeAt());
                for (Id v : rVoters)
                {
                    Command c = command(cluster.get(v), key, r);
                    Assertions.assertNotNull(c, "replica " + v + " has no R");
                    Assertions.assertEquals(Status.PreAccepted, c.status());
                    Assertions.assertEquals(r, c.executeAt());
                }
            }, 10);
            Command r1 = command(coordR, key, r);
            Assertions.assertFalse(r1.partialDeps().contains(w), "R's fast-path deps at 1 contain W: " + r1.partialDeps());

            // phase 3: 7 recovers R and commits it at its txnId (R's execution then waits, and is not needed)
            phase.set(3);
            recover(recoverR, r, txnR);
            spinUntilSuccess(() -> {
                for (Id v : wRecoveryQuorum)
                {
                    Command c = command(cluster.get(v), key, r);
                    Assertions.assertNotNull(c, "replica " + v + " has no R");
                    Assertions.assertTrue(c.hasBeen(Status.Committed), "replica " + v + " R=" + c.saveStatus());
                    Assertions.assertEquals(r, c.executeAt());
                }
            }, 10);

            // phase 4: 6 recovers W
            phase.set(4);
            Object outcome = recover(recoverW, w, txnW).get(20, TimeUnit.SECONDS);
            StringBuilder state = new StringBuilder("W recovery outcome=" + outcome);
            for (int i = 2 ; i <= 7 ; ++i)
            {
                Command cw = command(cluster.get(i), key, w), cr = command(cluster.get(i), key, r);
                state.append("; ").append(i).append(": W=").append(cw == null ? null : cw.saveStatus() + "@" + cw.executeAt())
                     .append(" R deps=").append(cr == null ? null : cr.partialDeps());
            }
            // W's decision at its recovery coordinator (Invalidated, or Committed with an executeAt)
            Command w6 = command(recoverW, key, w);
            Assertions.assertTrue(w6.hasBeen(Status.Committed), "W's recovery did not decide W at 6: " + state);
            if (w6.status() != Status.Invalidated)
                Assertions.assertTrue(w6.executeAt().compareTo(r) > 0, "W committed before R, which executed at 1 without W: " + state);
            for (int i = 2 ; i <= 7 ; ++i)
            {
                Command cw = command(cluster.get(i), key, w);
                if (cw != null && cw.hasBeen(Status.Committed) && !cw.hasBeen(Status.Truncated) && cw.status() != Status.Invalidated)
                    Assertions.assertTrue(cw.executeAt().compareTo(r) > 0, "W committed before R, which executed at 1 without W: " + state);
            }
        }
    }
}
