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

import accord.api.RoutingKey;
import accord.impl.IntKey;
import accord.local.CommandSummaries.Relevance;
import accord.local.CommandSummaries.SummaryLoader;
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

/**
 * An exclusive sync point's {@link SummaryLoader} may skip a transaction decided by an earlier sync point, whatever its
 * own state, but must never skip one that {@link DepsCalculator.MinDependencyCalculator#include} would include.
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
        return loader(maxDecidedRX, primaryTxnId, searchFor, FindKeys.CONFLICTS);
    }

    private static SummaryLoader loader(MaxDecidedRX maxDecidedRX, TxnId primaryTxnId, Ranges searchFor, FindKeys findKeys)
    {
        return SummaryLoader.loader(null, RedundantBefore.EMPTY, maxDecidedRX, primaryTxnId, primaryTxnId, findKeys, searchFor,
                                    (p, rb, mx, primary, search, kinds, min, executeAt, find) -> new SummaryLoader(rb, mx, primary, search, kinds, min, executeAt, find));
    }

    private static Relevance relevance(SummaryLoader loader, TxnId txnId, Durability durability, Ranges participants)
    {
        return loader.relevance(txnId, SaveStatus.Stable, durability, txnId, participants);
    }

    @Test
    public void decided()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.update(ALL, EARLIER_RX);
        SummaryLoader loader = loader(mdx, RX, ALL);
        // whether or not the transaction is durably committed
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, ALL)).isEqualTo(IRRELEVANT);
        Assertions.assertThat(relevance(loader, WRITE, Durability.DurablyCommitted, ALL)).isEqualTo(IRRELEVANT);
        Assertions.assertThat(loader.maxRelevance(WRITE, null, null, null, null)).isEqualTo(IRRELEVANT);
    }

    @Test
    public void partlyDecided()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.update(Ranges.of(range(0, 50)), EARLIER_RX);
        // the loader-wide minimum cannot filter, nor can the participants as a whole
        Assertions.assertThat(relevance(loader(mdx, RX, ALL), WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
        Assertions.assertThat(loader(mdx, RX, ALL).maxRelevance(WRITE, null, null, null, null)).isEqualTo(ACTIVE);
        // but the participants alone may
        Assertions.assertThat(relevance(loader(mdx, RX, ALL), WRITE, Durability.NotDurable, Ranges.of(range(10, 40)))).isEqualTo(IRRELEVANT);
    }

    @Test
    public void laterSyncPointDecided()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.update(ALL, EARLIER_RX).update(Ranges.of(range(40, 60)), LATER_RX);
        SummaryLoader loader = loader(mdx, RX, ALL);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
        Assertions.assertThat(relevance(loader, WRITE, Durability.NotDurable, Ranges.of(range(0, 40)))).isEqualTo(IRRELEVANT);
    }

    @Test
    public void visibilitySyncPointDoesNotFilter()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.update(ALL, EARLIER_RX);
        TxnId rv = new TxnId(2, 100, Kind.VisibilitySyncPoint, Domain.Range, NODE);
        Assertions.assertThat(relevance(loader(mdx, rv, ALL), WRITE, Durability.NotDurable, ALL)).isEqualTo(ACTIVE);
    }

    /**
     * Recovery finding superseding transactions must not skip a key, or a range transaction, decided by an earlier sync
     * point: it may hold a transaction that executes after us without witnessing us.
     */
    @Test
    public void supersedingDoesNotFilter()
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY.update(ALL, EARLIER_RX);
        RoutingKey key = IntKey.routing(10);
        TxnId keyWrite = new TxnId(1, 20, Kind.Write, Domain.Key, NODE);

        SummaryLoader conflicts = loader(mdx, RX, ALL, FindKeys.CONFLICTS);
        Assertions.assertThat(conflicts.isRelevant(key, keyWrite)).isFalse();
        Assertions.assertThat(conflicts.isRelevant(range(0, 50), keyWrite)).isFalse();
        Assertions.assertThat(relevance(conflicts, WRITE, Durability.NotDurable, ALL)).isEqualTo(IRRELEVANT);

        SummaryLoader superseding = loader(mdx, RX, ALL, FindKeys.SUPERSEDING);
        Assertions.assertThat(superseding.isRelevant(key, keyWrite)).isTrue();
        Assertions.assertThat(superseding.isRelevant(range(0, 50), keyWrite)).isTrue();
        Assertions.assertThat(relevance(superseding, WRITE, Durability.NotDurable, ALL).is(ACTIVE)).isTrue();
    }

    @Test
    public void neverExceedsMinDependencyCalculator()
    {
        int[] filtered = new int[1];
        for (int i = 0 ; i < 200 ; ++i)
            RandomTestRunner.test().check(rs -> neverExceedsMinDependencyCalculator(rs, filtered));
        Assertions.assertThat(filtered[0]).describedAs("the decided filter was never exercised").isGreaterThan(0);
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

    private static void neverExceedsMinDependencyCalculator(RandomSource rs, int[] filtered)
    {
        MaxDecidedRX mdx = MaxDecidedRX.EMPTY;
        int updates = rs.nextInt(1, 10);
        for (int i = 0 ; i < updates ; ++i) // sync points both before and after RX
            mdx = mdx.update(Ranges.of(randomRange(rs)), randomRx(rs, 200));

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
                Assertions.assertThat(calculator.include(range, txnId)).describedAs("%s skipped but included for %s", txnId, range).isFalse();
            ++filtered[0];
        }
    }
}
