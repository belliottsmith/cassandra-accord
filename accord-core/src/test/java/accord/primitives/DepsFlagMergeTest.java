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

package accord.primitives;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.IntKey;
import accord.local.Node;

import static accord.primitives.Routable.Domain.Key;
import static accord.primitives.Routable.Domain.Range;
import static accord.primitives.Timestamp.Flag.SHARD_BOUND;
import static accord.primitives.Timestamp.Flag.UNSTABLE;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.primitives.Txn.Kind.Write;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Merging two copies of a TxnId that differ in (merge) flags must yield their union, whatever the order of the inputs,
 * whether one input is a structural superset of the other, and whichever orientation (by key or by TxnId) is used.
 */
public class DepsFlagMergeTest
{
    private static final int[][] FLAGS = { { SHARD_BOUND.bit, 0 }, { 0, SHARD_BOUND.bit }, { UNSTABLE.bit, SHARD_BOUND.bit } };

    // each shape is a pair of inputs, each a list of {key or range index, txn index}; the flagged txn is index 0
    private static final int[][][][] SHAPES = {
        { { { 0, 0 } },           { { 0, 0 } } },           // equal
        { { { 0, 0 }, { 1, 0 } }, { { 0, 0 } } },           // left has the txn on more keys
        { { { 0, 0 } },           { { 0, 0 }, { 1, 0 } } }, // right has the txn on more keys
        { { { 0, 0 }, { 0, 1 } }, { { 0, 0 } } },           // left has more txns
        { { { 0, 0 } },           { { 0, 0 }, { 0, 1 } } }, // right has more txns
        { { { 0, 0 } },           { { 1, 0 } } },           // disjoint keys
        { { { 0, 0 }, { 1, 1 } }, { { 1, 0 } } },
    };

    private static final RoutingKey[] KEYS = { IntKey.routing(10), IntKey.routing(20) };
    private static final accord.primitives.Range[] RANGES = { IntKey.range(0, 10), IntKey.range(10, 20) };
    private static final TxnId[] KEY_TXNIDS = { txnId(5, Write, Key), txnId(7, Write, Key) };
    private static final TxnId[] RANGE_TXNIDS = { txnId(5, ExclusiveSyncPoint, Range), txnId(7, ExclusiveSyncPoint, Range) };

    private static TxnId txnId(int hlc, Txn.Kind kind, Routable.Domain domain)
    {
        return new TxnId(1, hlc, kind, domain, new Node.Id(1));
    }

    private static int flagsOf(TxnId txnId)
    {
        return txnId.flags() & Timestamp.NON_IDENTITY_FLAGS;
    }

    private static KeyDeps keyDeps(int[][] entries, int flags, boolean byTxnId)
    {
        try (KeyDeps.Builder builder = KeyDeps.builder())
        {
            int[][] sorted = entries.clone();
            Arrays.sort(sorted, (a, b) -> a[0] != b[0] ? Integer.compare(a[0], b[0]) : Integer.compare(a[1], b[1]));
            for (int[] e : sorted)
                builder.add(KEYS[e[0]], e[1] == 0 ? KEY_TXNIDS[0].addFlags(flags) : KEY_TXNIDS[e[1]]);
            KeyDeps deps = builder.build();
            if (!byTxnId)
                return deps;
            return KeyDeps.SerializerSupport.create(deps.keys, deps.txnIds, null, KeyDeps.SerializerSupport.txnIdsToKeys(deps));
        }
    }

    private static RangeDeps rangeDeps(int[][] entries, int flags, boolean byTxnId)
    {
        try (RangeDeps.BuilderByRange builder = RangeDeps.builderByRange())
        {
            int[][] sorted = entries.clone();
            Arrays.sort(sorted, (a, b) -> a[0] != b[0] ? Integer.compare(a[0], b[0]) : Integer.compare(a[1], b[1]));
            for (int[] e : sorted)
                builder.add(RANGES[e[0]], e[1] == 0 ? RANGE_TXNIDS[0].addFlags(flags) : RANGE_TXNIDS[e[1]]);
            RangeDeps deps = builder.build();
            if (!byTxnId)
                return deps;
            return RangeDeps.SerializerSupport.create(deps.ranges, deps.txnIds, null, RangeDeps.SerializerSupport.txnIdsToRanges(deps));
        }
    }

    private static int[][] union(int[][] a, int[][] b)
    {
        return Stream.concat(Arrays.stream(a), Arrays.stream(b))
                     .map(e -> e[0] + "," + e[1]).distinct()
                     .map(s -> new int[] { Integer.parseInt(s.split(",")[0]), Integer.parseInt(s.split(",")[1]) })
                     .toArray(int[][]::new);
    }

    private interface Factory<D> { D create(int[][] entries, int flags, boolean byTxnId); }

    private <D> void check(String kind, Factory<D> factory, Function<D, List<TxnId>> txnIds,
                                  BiFunction<D, D, D> with, Function<List<D>, D> merge)
    {
        for (int[][][] shape : SHAPES)
        {
            for (int[] flags : FLAGS)
            {
                int expectFlags = flags[0] | flags[1];
                D expect = factory.create(union(shape[0], shape[1]), expectFlags, false);
                for (int orientation = 0 ; orientation < 4 ; ++orientation)
                {
                    D left = factory.create(shape[0], flags[0], (orientation & 1) != 0);
                    D right = factory.create(shape[1], flags[1], (orientation & 2) != 0);
                    String desc = kind + " " + Arrays.deepToString(shape) + " flags " + Arrays.toString(flags) + " orientation " + orientation;
                    assertMerged(desc + " with", expect, expectFlags, with.apply(left, right), txnIds);
                    assertMerged(desc + " with (reversed)", expect, expectFlags, with.apply(right, left), txnIds);
                    if (orientation == 0)
                    {
                        assertMerged(desc + " merge", expect, expectFlags, merge.apply(List.of(left, right)), txnIds);
                        assertMerged(desc + " merge (reversed)", expect, expectFlags, merge.apply(List.of(right, left)), txnIds);
                        assertMerged(desc + " merge (three)", expect, expectFlags, merge.apply(List.of(left, right, left)), txnIds);
                        assertMerged(desc + " merge (three, reversed)", expect, expectFlags, merge.apply(List.of(right, left, right)), txnIds);
                    }
                }
            }
        }
    }

    private final List<String> failures = new ArrayList<>();

    @AfterEach
    public void reportFailures()
    {
        assertEquals(List.of(), failures, failures.size() + " failures");
    }

    private <D> void assertMerged(String desc, D expect, int expectFlags, D actual, Function<D, List<TxnId>> txnIds)
    {
        if (!expect.equals(actual))
            failures.add(desc + ": expected " + expect + " but was " + actual);
        else
            check(desc, expectFlags, txnIds.apply(actual).get(0));
    }

    private void check(String desc, int expectFlags, TxnId actual)
    {
        if (expectFlags != flagsOf(actual))
            failures.add(desc + ": expected flags " + expectFlags + " but was " + flagsOf(actual));
    }

    @Test
    public void keyDeps()
    {
        check("KeyDeps", DepsFlagMergeTest::keyDeps, KeyDeps::txnIdsWithFlags, KeyDeps::with,
              list -> KeyDeps.merge(list.stream()));
    }

    @Test
    public void rangeDeps()
    {
        check("RangeDeps", DepsFlagMergeTest::rangeDeps, RangeDeps::txnIdsWithFlags, RangeDeps::with,
              list -> RangeDeps.merge(list.stream()));
    }

    @Test
    public void deps()
    {
        check("Deps", (entries, flags, byTxnId) -> new Deps(keyDeps(entries, flags, byTxnId), rangeDeps(entries, flags, byTxnId)),
              d -> d.rangeDeps.txnIdsWithFlags(), Deps::with,
              list -> Deps.merge(list, list.size(), List::get, Function.identity()));
        check("Deps", (entries, flags, byTxnId) -> new Deps(keyDeps(entries, flags, byTxnId), rangeDeps(entries, flags, byTxnId)),
              d -> d.keyDeps.txnIdsWithFlags(), Deps::with,
              list -> Deps.merge(list, list.size(), List::get, Function.identity()));
    }

    @Test
    public void keyBuilder()
    {
        for (int[] flags : FLAGS)
        {
            int expectFlags = flags[0] | flags[1];
            TxnId a = KEY_TXNIDS[0].addFlags(flags[0]), b = KEY_TXNIDS[0].addFlags(flags[1]);
            String desc = Arrays.toString(flags);

            // the same txn on two keys
            try (KeyDeps.Builder builder = KeyDeps.builder())
            {
                builder.add(KEYS[0], a);
                builder.add(KEYS[1], b);
                check(desc, expectFlags, builder.build().txnIdsWithFlags().get(0));
            }

            // the same txn twice on one key, out of order
            try (KeyDeps.Builder builder = KeyDeps.builder())
            {
                builder.add(KEYS[0], KEY_TXNIDS[1]);
                builder.add(KEYS[0], a);
                builder.add(KEYS[0], b);
                KeyDeps deps = builder.build();
                assertEquals(2, deps.txnIdCount(), desc);
                check(desc, expectFlags, deps.txnIdsWithFlags().get(0));
            }
        }
    }

    @Test
    public void rangeBuilder()
    {
        for (int[] flags : FLAGS)
        {
            int expectFlags = flags[0] | flags[1];
            TxnId a = RANGE_TXNIDS[0].addFlags(flags[0]), b = RANGE_TXNIDS[0].addFlags(flags[1]);
            for (boolean byTxnId : new boolean[] { false, true })
            {
                String desc = Arrays.toString(flags) + " byTxnId " + byTxnId;

                // the same txn on two ranges
                try (Deps.Builder builder = Deps.builder(byTxnId))
                {
                    builder.add(RANGES[0], a);
                    builder.add(RANGES[1], b);
                    check(desc, expectFlags, builder.build().rangeDeps.txnIdsWithFlags().get(0));
                }

                // the same txn on overlapping ranges (merged into one range by BuilderByTxnId)
                try (Deps.Builder builder = Deps.builder(byTxnId))
                {
                    builder.add(IntKey.range(0, 10), a);
                    builder.add(IntKey.range(5, 15), b);
                    check(desc, expectFlags, builder.build().rangeDeps.txnIdsWithFlags().get(0));
                }

                // the same txn twice on one range
                try (Deps.Builder builder = Deps.builder(byTxnId))
                {
                    builder.add(RANGES[0], a);
                    builder.add(RANGES[0], b);
                    RangeDeps deps = builder.build().rangeDeps;
                    assertEquals(1, deps.txnIdCount(), desc);
                    check(desc, expectFlags, deps.txnIdsWithFlags().get(0));
                }
            }
        }
    }

    @Test
    public void onlyDepsFlags()
    {
        for (int bit = 1 << Timestamp.NON_IDENTITY_FLAGS_SHIFT ; (bit & Timestamp.NON_IDENTITY_FLAGS) != 0 ; bit <<= 1)
        {
            boolean permitted = (bit & Timestamp.DEPS_FLAGS) != 0;
            TxnId key = KEY_TXNIDS[0].addFlags(bit), range = RANGE_TXNIDS[0].addFlags(bit);
            for (boolean byTxnId : new boolean[] { false, true })
            {
                try (Deps.Builder builder = Deps.builder(byTxnId))
                {
                    assertPermitted(permitted, bit, () -> builder.add(KEYS[0], key));
                    assertPermitted(permitted, bit, () -> builder.add(RANGES[0], range));
                }
            }
            try (RangeDeps.BuilderByRange builder = RangeDeps.builderByRange())
            {
                assertPermitted(permitted, bit, () -> builder.add(RANGES[0], range));
            }
        }
    }

    private static void assertPermitted(boolean permitted, int bit, Runnable add)
    {
        if (permitted) add.run();
        else assertThrows(IllegalStateException.class, add::run, Integer.toHexString(bit));
    }
}
