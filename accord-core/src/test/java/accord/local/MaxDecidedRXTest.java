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

    @Test
    public void appliedAtQuorumMatchesRedundantBefore()
    {
        for (int i = 0 ; i < 200 ; ++i)
            RandomTestRunner.test().check(MaxDecidedRXTest::appliedAtQuorumMatchesRedundantBefore);
    }

    private static void appliedAtQuorumMatchesRedundantBefore(RandomSource rs)
    {
        RedundantBefore redundantBefore = RedundantBefore.create(Ranges.of(range(0, KEYS)), TxnId.NONE, SomeStatus.NONE);
        MaxDecidedRX incremental = MaxDecidedRX.EMPTY;
        int updates = rs.nextInt(1, 20);
        for (int i = 0 ; i < updates ; ++i)
        {
            if (rs.decide(0.3f))
            {
                // deciding a sync point must not disturb appliedAtQuorum
                incremental = incremental.withDecided(Ranges.of(randomRange(rs)), syncId(rs));
                continue;
            }

            SomeStatus status = rs.pick(STATUSES);
            TxnId bound = syncId(rs);
            if (status == SomeStatus.GC_BEFORE_AND_LOCALLY_DURABLE || rs.nextBoolean())
                bound = bound.addFlag(SHARD_BOUND);
            Ranges ranges = Ranges.of(randomRange(rs));
            RedundantBefore add = RedundantBefore.create(ranges, bound, status);
            redundantBefore = RedundantBefore.merge(redundantBefore, add);
            if (status.is(QUORUM_APPLIED))
                incremental = incremental.withAppliedAtQuorum(ranges, bound);
        }

        for (int i = 0 ; i < 200 ; ++i)
        {
            TxnId txnId = txnId(rs);
            int key = rs.nextInt(0, KEYS);
            boolean expect = redundantBefore.status(txnId, null, routing(key)).all(QUORUM_APPLIED);
            Assertions.assertThat(incremental.get(routing(key)).isQuorumApplied(txnId)).describedAs("%s at %d", txnId, key).isEqualTo(expect);

            Range range = randomRange(rs);
            expect = redundantBefore.status(txnId, null, Ranges.of(range)).all(QUORUM_APPLIED);
            Assertions.assertThat(incremental.min(Ranges.of(range)).isQuorumApplied(txnId)).describedAs("%s at %s", txnId, range).isEqualTo(expect);
        }
    }

    @Test
    public void decidedIndependentOfAppliedAtQuorum()
    {
        TxnId rx1 = new TxnId(1, 10, Kind.ExclusiveSyncPoint, Domain.Range, new Node.Id(1));
        TxnId rx2 = new TxnId(1, 20, Kind.ExclusiveSyncPoint, Domain.Range, new Node.Id(1));
        TxnId rx3 = new TxnId(1, 30, Kind.ExclusiveSyncPoint, Domain.Range, new Node.Id(1));
        TxnId write = new TxnId(1, 15, Kind.Write, Domain.Key, new Node.Id(2));

        MaxDecidedRX maxDecidedRX = MaxDecidedRX.EMPTY.withDecided(Ranges.of(range(0, 10)), rx1)
                                                      .withAppliedAtQuorum(Ranges.of(range(5, 20)), rx2);

        DecidedRX decided = maxDecidedRX.get(routing(6));
        Assertions.assertThat(decided.any).isEqualTo(rx1);
        Assertions.assertThat(decided.appliedAtQuorum).isEqualTo(rx2);
        Assertions.assertThat(decided.isQuorumApplied(write)).isTrue();
        Assertions.assertThat(decided.isQuorumApplied(rx2)).isTrue();
        Assertions.assertThat(decided.isQuorumApplied(rx3)).isFalse();

        // not decided locally, but applied at a quorum
        DecidedRX undecided = maxDecidedRX.get(routing(15));
        Assertions.assertThat(undecided.any).isEqualTo(TxnId.NONE);
        Assertions.assertThat(undecided.excludeDecided(rx1)).isFalse();
        Assertions.assertThat(undecided.isQuorumApplied(rx1)).isTrue();

        // a later sync point is decided, so we may not filter by it, but appliedAtQuorum remains a fact
        Assertions.assertThat(decided.forDeps(rx1)).isNull();
        Assertions.assertThat(decided.forDeps(rx2)).isSameAs(decided);
        Assertions.assertThat(maxDecidedRX.forDeps(routing(6), rx1)).isNull();

        // minimum across a range, including where nothing is applied at quorum
        Assertions.assertThat(maxDecidedRX.min(Ranges.of(range(5, 20))).appliedAtQuorum).isEqualTo(rx2);
        Assertions.assertThat(maxDecidedRX.min(Ranges.of(range(0, 20))).appliedAtQuorum).isEqualTo(TxnId.NONE);
        Assertions.assertThat(maxDecidedRX.max(Ranges.of(range(0, 20)), DecidedRX.NONE).appliedAtQuorum).isEqualTo(rx2);
    }
}
