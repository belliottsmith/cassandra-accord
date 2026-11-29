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

import java.util.function.LongSupplier;

import accord.local.Node;
import accord.local.UniqueTimeService;
import accord.utils.Invariants;
import org.agrona.collections.LongHashSet;

/**
 * A {@link UniqueTimeService} whose values are decided by a {@link Policy}, so that a simulation may take direct
 * control of TxnId, executeAt (on conflict) and Ballot issuance. Whatever the policy decides is validated against
 * the guarantees the API offers:
 *  - every value issued by a node is unique to that node
 *  - every value is greater than the {@code greaterThan} parameter
 *  - {@link #uniqueNow} is greater than every value previously issued by this node (including stale values)
 *
 * The minimum legal value is never less than the node's clock; since the clock in a directed simulation is frozen
 * except where explicitly advanced, the policy may treat this as a logical clock.
 */
public class DirectedUniqueTimes implements UniqueTimeService
{
    public enum Kind { NOW, STALE, STALE_RESERVED }

    public interface Policy
    {
        /**
         * @param minimum the minimum legal value; any value greater than or equal to this that has not been issued is legal
         * @return the value to issue, which must be legal
         */
        long choose(Node.Id node, Kind kind, long greaterThan, long minimum);
    }

    final Node.Id node;
    final LongSupplier now;
    final LongHashSet issued = new LongHashSet();
    final Policy policy;
    long max = Long.MIN_VALUE;

    public DirectedUniqueTimes(Node.Id node, LongSupplier now, Policy policy)
    {
        this.node = node;
        this.now = now;
        this.policy = policy;
    }

    @Override
    public long uniqueNow(long greaterThan)
    {
        long minimum = Math.max(now.getAsLong(), Math.max(greaterThan, max) + 1);
        return issue(Kind.NOW, greaterThan, minimum);
    }

    @Override
    public long uniqueStale(long greaterThan)
    {
        return issue(Kind.STALE, greaterThan, nextUnissued(greaterThan + 1));
    }

    @Override
    public long uniqueStaleReserved(long greaterThan)
    {
        return issue(Kind.STALE_RESERVED, greaterThan, nextUnissued(greaterThan + 1));
    }

    private long nextUnissued(long from)
    {
        while (issued.contains(from))
            ++from;
        return from;
    }

    private long issue(Kind kind, long greaterThan, long minimum)
    {
        long result = policy.choose(node, kind, greaterThan, minimum);
        Invariants.require(result > greaterThan, "%s issued %d for %s, which is not greater than %d", node, result, kind, greaterThan);
        Invariants.require(kind != Kind.NOW || result > max, "%s issued %d for %s, which is not greater than prior value %d", node, result, kind, max);
        Invariants.require(issued.add(result), "%s issued %d for %s, which has already been issued", node, result, kind);
        max = Math.max(max, result);
        return result;
    }
}
