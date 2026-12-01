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

package accord.local;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.local.MaxDecidedRX.DecidedRX;
import accord.local.RedundantStatus.SomeStatus;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;
import accord.utils.RandomSource;
import accord.utils.RandomTestRunner;

import static accord.impl.IntKey.range;
import static accord.impl.IntKey.routing;
import static accord.local.RedundantStatus.Property.QUORUM_APPLIED;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;

/**
 * {@link DecidedRX#appliedAtQuorum} mirrors {@link RedundantStatus.Property#QUORUM_APPLIED}, so that sync points may
 * consult it alongside the decided bounds rather than querying {@link RedundantBefore} per key.
 */
public class MaxDecidedRXTest
{
    private static final int KEYS = 100;
    private static final SomeStatus[] STATUSES = {
        SomeStatus.QUORUM_APPLIED_ONLY,
        SomeStatus.SHARD_APPLIED_ONLY,
        SomeStatus.GC_BEFORE_AND_LOCALLY_DURABLE,
        SomeStatus.LOCALLY_APPLIED_ONLY,
        SomeStatus.LOCALLY_WITNESSED_ONLY
    };

    private static TxnId txnId(RandomSource rs)
    {
        return txnId(rs, rs.decide(0.5f) ? Kind.ExclusiveSyncPoint : Kind.Write);
    }

    private static TxnId syncId(RandomSource rs)
    {
        return txnId(rs, Kind.ExclusiveSyncPoint);
    }

    private static TxnId txnId(RandomSource rs, Kind kind)
    {
        Domain domain = kind == Kind.ExclusiveSyncPoint ? Domain.Range : Domain.Key;
        return new TxnId(rs.nextInt(1, 3), rs.nextInt(1, 50), kind, domain, new Node.Id(rs.nextInt(1, 4)));
    }

    private static Range randomRange(RandomSource rs)
    {
        int start = rs.nextInt(0, KEYS - 1);
        return range(start, rs.nextInt(start + 1, KEYS));
    }

}
