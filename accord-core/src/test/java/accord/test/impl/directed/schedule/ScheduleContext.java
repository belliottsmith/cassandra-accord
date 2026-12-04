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

package accord.test.impl.directed.schedule;

import java.util.List;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.topology.Shard;

/**
 * What a {@link ScheduleDirector} needs to know of the run's configuration: its transactions, identified by the index
 * of their client request ({@code op}, labelled {@code T<op>})
 */
public interface ScheduleContext
{
    int txnCount();

    /** @return the transaction's TxnId, once its coordinator has issued it */
    @Nullable TxnId txnId(int op);

    /** @return the shards of the transaction's keys (in its TxnId's epoch), once issued */
    List<Shard> shards(int op);

    /** @return the node chosen to coordinate the transaction (before it is issued, as afterwards) */
    Id coordinator(int op);

    /** @return the shards replicating the scenario's keys (in the first epoch): the scope of the failure budget */
    List<Shard> keyShards();

    /**
     * Tell the transaction's client its outcome from a reachable replica that knows it (the client model: a client
     * may learn its outcome from any node, not only its coordinator)
     * @return true if the client was told
     */
    boolean notifyClient(int op, java.util.function.Predicate<Id> reachable);

    /**
     * Tell the transaction's client it is lost (as a client timing out would conclude), if no reachable node knows its
     * definition or outcome, so that none can complete it: e.g. it is known only to its isolated coordinator
     * @return true if the client was told
     */
    boolean giveUpIfUnknown(int op, java.util.function.Predicate<Id> reachable);

    /** @return true once the transaction's client has received its outcome */
    boolean isComplete(int op);

    /**
     * @return the PreAccept vote injected at the replica for the transaction (see {@code Plan.Vote}: e.g. BUMP,
     *         REJECT), if any: a role of the configuration (see plans/archive/REFACTOR_PLAN.md, stage 2)
     */
    default @Nullable String vote(int op, Id node)
    {
        return null;
    }

    /** @return the CPU seconds a run may take before it is abandoned as inconclusive */
    double maxRunCpuSeconds();

    /** @return the transaction's full route, as some node knows it, or null if none does yet (see Track A2's direct starts) */
    default @Nullable accord.primitives.FullRoute<?> route(int op)
    {
        return null;
    }
    /**
     * @return the transaction's witnesses so far, as the {@code ProtocolModel} has seen its messages (see
     *         {@code Roles.PLACEMENT}): the replicas some round of its consensus has been delivered to, at any ballot,
     *         and the coordinators of those rounds that replicate it (which process their own requests locally); empty
     *         if it has not been issued
     */
    default java.util.Set<Id> witnesses(int op)
    {
        return java.util.Set.of();
    }
    /** @return the keys of the transaction's plan (by index), known from the start, or null if unknown (then every transaction is taken to share them) */
    default @Nullable int[] keys(int op)
    {
        return null;
    }
    /** @return whether the transaction's plan is a write (known from the start; true if unknown: every pair then conflicts) */
    default boolean isWrite(int op)
    {
        return true;
    }
    /** @return the index, in {@link #shards}' order, of the shard holding the transaction's key {@code keyIndex} (by its plan's order), or -1 if unknown or not issued */
    default int shardOfKey(int op, int keyIndex)
    {
        return -1;
    }
    /** @return the transaction's definition, as its client submitted it, once issued (see {@code Schedule.RecoveryStart#RECOVER}) */
    default @Nullable accord.primitives.Txn txn(int op)
    {
        return null;
    }
}
