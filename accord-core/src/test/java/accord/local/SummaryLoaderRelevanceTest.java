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

import accord.local.CommandSummaries.Relevance;
import accord.local.CommandSummaries.SummaryLoader;
import accord.local.RedundantStatus.SomeStatus;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.SaveStatus;
import accord.primitives.Status.Durability;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;
import accord.utils.RandomSource;
import accord.utils.RandomTestRunner;

import static accord.impl.IntKey.range;
import static accord.local.CommandSummaries.Relevance.ACTIVE;
import static accord.local.CommandSummaries.Relevance.IRRELEVANT;
import static accord.primitives.Routables.Slice.Minimal;
import static accord.primitives.Timestamp.Flag.HLC_BOUND;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;

/**
 * An exclusive sync point's {@link SummaryLoader} may skip a range transaction decided by an earlier sync point once it
 * is a sync point, durably committed or applied at a quorum, but must never skip one that
 * {@link DepsCalculator.MinDependencyCalculator#include} would include.
 */
public class SummaryLoaderRelevanceTest
{
    private static final int KEYS = 100;
    private static final Node.Id NODE = new Node.Id(1);
    private static final TxnId RX = rx(2, 100);
    private static final TxnId EARLIER_RX = rx(1, 50).addFlag(HLC_BOUND);
    private static final TxnId LATER_RX = rx(2, 150).addFlag(HLC_BOUND);
    private static final TxnId WRITE = new TxnId(1, 20, Kind.Write, Domain.Range, NODE);
    private static final Ranges ALL = Ranges.of(range(0, KEYS));

    private static TxnId rx(long epoch, long hlc)
    {
        return new TxnId(epoch, hlc, Kind.ExclusiveSyncPoint, Domain.Range, NODE);
    }

    private static SummaryLoader loader(MaxDecidedRX maxDecidedRX, TxnId primaryTxnId, Ranges searchFor)
    {
        return SummaryLoader.loader(null, RedundantBefore.EMPTY, maxDecidedRX, primaryTxnId, primaryTxnId, FindKeys.CONFLICTS, searchFor,
                                    (p, rb, mx, primary, search, kinds, min, executeAt, find) -> new SummaryLoader(rb, mx, primary, search, kinds, min, executeAt, find));
    }

    private static MaxDecidedRX maxDecidedRX(Ranges decided, TxnId decidedBy, Ranges quorumApplied, TxnId appliedBy)
    {
        return MaxDecidedRX.EMPTY.withDecided(decided, decidedBy)
                                 .withAppliedAtQuorum(quorumApplied, appliedBy.addFlag(SHARD_BOUND));
    }

    private static Relevance relevance(SummaryLoader loader, TxnId txnId, Durability durability, Ranges participants)
    {
        return loader.relevance(txnId, SaveStatus.Stable, durability, txnId, participants);
    }

    @Test
    public void decidedAndQuorumApplied()
    {
        MaxDecidedRX mdx = maxDecidedRX(ALL, EARLIER_RX, ALL, EARLIER_RX);
        SummaryLoader loader = loader(mdx, RX, ALL);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, Ranges.of(range(0, 50)))).isEqualTo(IRRELEVANT);
        Assertions.assertThat(loader.maxRelevance(WRITE, null, null, null, null)).isEqualTo(IRRELEVANT);
    }

    @Test
    public void notQuorumApplied()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.withDecided(ALL, EARLIER_RX);
        SummaryLoader loader = loader(mdx, RX, ALL);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
        Assertions.assertThat(relevance(loader, WRITE, Durability.DurablyCommitted, ALL)).isEqualTo(IRRELEVANT);
    }

    @Test
    public void partlyQuorumApplied()
    {
        MaxDecidedRX mdx = maxDecidedRX(ALL, EARLIER_RX, Ranges.of(range(0, 50)), EARLIER_RX);
        // the loader-wide minimum cannot filter, nor can the participants as a whole
        Assertions.assertThat(relevance(loader(mdx, RX, ALL), WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
        Assertions.assertThat(loader(mdx, RX, ALL).maxRelevance(WRITE, null, null, null, null)).isEqualTo(ACTIVE);
        // but the participants alone may
        Assertions.assertThat(relevance(loader(mdx, RX, ALL), WRITE, Durability.NotDurable, Ranges.of(range(10, 40)))).isEqualTo(IRRELEVANT);
    }

    @Test
    public void laterSyncPointDecided()
    {
        MaxDecidedRX mdx = maxDecidedRX(ALL, EARLIER_RX, ALL, EARLIER_RX).withDecided(Ranges.of(range(40, 60)), LATER_RX);
        SummaryLoader loader = loader(mdx, RX, ALL);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, Ranges.of(range(0, 40)))).isEqualTo(IRRELEVANT);
    }

    @Test
    public void visibilitySyncPointDoesNotFilter()
    {
        MaxDecidedRX mdx = maxDecidedRX(ALL, EARLIER_RX, ALL, EARLIER_RX);
        TxnId rv = new TxnId(2, 100, Kind.VisibilitySyncPoint, Domain.Range, NODE);
        Assertions.assertThat(relevance(loader(mdx, rv, ALL), WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
    }

    @Test
    public void neverExceedsMinDependencyCalculator()
    {
        int[] filteredOnlyByQuorum = new int[1];
        for (int i = 0 ; i < 200 ; ++i)
            RandomTestRunner.test().check(rs -> neverExceedsMinDependencyCalculator(rs, filteredOnlyByQuorum));
        Assertions.assertThat(filteredOnlyByQuorum[0]).describedAs("the quorum applied filter was never exercised").isGreaterThan(0);
    }

    private static Range randomRange(RandomSource rs)
    {
        int start = rs.nextInt(0, KEYS - 1);
        return range(start, rs.nextInt(start + 1, KEYS));
    }

    private static Ranges randomRanges(RandomSource rs)
    {
        Ranges ranges = Ranges.EMPTY;
        int count = rs.nextInt(1, 4);
        for (int i = 0 ; i < count ; ++i)
            ranges = ranges.with(Ranges.of(randomRange(rs)));
        return ranges;
    }

    private static TxnId randomRx(RandomSource rs, int maxHlc)
    {
        TxnId rx = rx(rs.nextInt(1, 3), rs.nextInt(1, maxHlc));
        return rs.nextBoolean() ? rx.addFlag(HLC_BOUND) : rx;
    }

    private static void neverExceedsMinDependencyCalculator(RandomSource rs, int[] filteredOnlyByQuorum)
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY;
        RedundantBefore redundantBefore = RedundantBefore.create(ALL, TxnId.NONE, SomeStatus.NONE);
        int updates = rs.nextInt(1, 10);
        for (int i = 0 ; i < updates ; ++i)
        {
            // sync points both before and after RX
            if (rs.nextBoolean()) mdx = mdx.withDecided(Ranges.of(randomRange(rs)), randomRx(rs, 200));
            else
            {
                Ranges ranges = Ranges.of(randomRange(rs));
                TxnId rx = randomRx(rs, 100).addFlag(SHARD_BOUND);
                mdx = mdx.withAppliedAtQuorum(ranges, rx);
                redundantBefore = RedundantBefore.merge(redundantBefore, RedundantBefore.create(ranges, rx, SomeStatus.QUORUM_APPLIED_ONLY));
            }
        }

        Ranges searchFor = randomRanges(rs);
        SummaryLoader loader = loader(mdx, RX, searchFor);
        DepsCalculator.MinDependencyCalculator calculator = new DepsCalculator.MinDependencyCalculator(mdx, searchFor, RX);
        for (int i = 0 ; i < 50 ; ++i)
        {
            Kind kind = rs.pick(Kind.Write, Kind.Read, Kind.ExclusiveSyncPoint);
            TxnId txnId = new TxnId(rs.nextInt(1, 3), rs.nextInt(1, 100), kind, Domain.Range, new Node.Id(rs.nextInt(1, 4)));
            Durability durability = rs.pick(Durability.NotDurable, Durability.DurablyCommitted, Durability.AllQuorums);
            Ranges participants = randomRanges(rs);
            Ranges visited = participants.slice(searchFor, Minimal);
            if (visited.isEmpty())
                continue;

            Relevance full = relevance(loader, txnId, durability, participants);
            if (loader.maxRelevance(txnId, null, null, null, null) == IRRELEVANT)
                Assertions.assertThat(full).describedAs("%s pre-filtered but relevant", txnId).isEqualTo(IRRELEVANT);

            if (full.is(ACTIVE))
                continue;

            for (Range range : visited)
                Assertions.assertThat(calculator.include(durability, range, txnId)).describedAs("%s skipped but included for %s", txnId, range).isFalse();

            if (!txnId.isSyncPoint() && !durability.isDurablyCommitted())
                ++filteredOnlyByQuorum[0];
        }
    }
}
