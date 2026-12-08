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

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import accord.api.RoutingKey;
import accord.impl.IntKey;
import accord.local.RedundantStatus.SomeStatus;
import accord.local.RedundantStatus.Property;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.utils.RandomSource;
import accord.utils.RandomTestRunner;
import org.agrona.collections.Object2ObjectHashMap;
import org.assertj.core.api.Assertions;

import static accord.impl.IntKey.routing;
import static accord.local.RedundantStatus.ONLY_LE_MASK;
import static accord.local.RedundantStatus.UNREADY_MERGE_MASK;
import static accord.local.RedundantStatus.Property.UNREADY;
import static accord.local.RedundantStatus.selectOrCreate;
import static accord.local.RedundantStatus.toAll;

public class RedundantBeforeTest
{
    @Test
    public void test()
    {
        for (int i = 0; i < 100 ; ++i)
        {
            RandomTestRunner.test().check(rs -> {
                test(rs, 1000, 10, rs.nextInt(2, 10), 1024, rs.nextInt(2, 4), 128 * rs.nextInt(1, 16));
            });
        }
    }

    @Test
    public void testPreferring()
    {
        TxnId earlier = new TxnId(1, 10, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);
        TxnId later = new TxnId(1, 20, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);
        RedundantBefore prefer = RedundantBefore.create(Ranges.of(IntKey.range(0, 10), IntKey.range(20, 30)), earlier, SomeStatus.LOCALLY_DURABLE_TO_COMMAND_STORE_ONLY);
        RedundantBefore otherwise = RedundantBefore.create(Ranges.of(IntKey.range(5, 40)), later, SomeStatus.LOCALLY_DURABLE_TO_COMMAND_STORE_ONLY);
        RedundantBefore preferring = RedundantBefore.preferring(prefer, otherwise);

        Assertions.assertThat(preferring.ranges(Objects::nonNull).mergeTouching()).isEqualTo(Ranges.of(IntKey.range(0, 40)));
        for (int key : new int[] { 1, 5, 6, 9, 21, 29 })
            Assertions.assertThat(preferring.get(routing(key)).maxBound(Property.LOCALLY_DURABLE_TO_COMMAND_STORE)).describedAs("%d", key).isEqualTo(earlier);
        for (int key : new int[] { 11, 19, 31, 39 })
            Assertions.assertThat(preferring.get(routing(key)).maxBound(Property.LOCALLY_DURABLE_TO_COMMAND_STORE)).describedAs("%d", key).isEqualTo(later);
    }

    /**
     * A replica reports as its dependency bound a sync point it has applied both locally and at the shard, or one a
     * peer reported to it ({@link Property#WITNESSED_SHARD_BOUND}), including while it is bootstrapping past it.
     */
    @Test
    public void depBound()
    {
        Ranges ranges = Ranges.of(IntKey.range(0, 10));
        RoutingKey key = routing(5);
        TxnId d = new TxnId(1, 10, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);
        TxnId bootstrap = new TxnId(2, 20, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);
        TxnId e = new TxnId(2, 30, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);

        // applied locally, or at the shard, alone is not enough
        Assertions.assertThat(RedundantBefore.create(ranges, d, SomeStatus.LOCALLY_APPLIED_ONLY).get(key).depBound).isNull();
        Assertions.assertThat(RedundantBefore.create(ranges, d, SomeStatus.SHARD_APPLIED_ONLY).get(key).depBound).isNull();

        // a new owner, unready until its bootstrap point, reports the bound a peer reported to it
        RedundantBefore redundantBefore = RedundantBefore.create(ranges, bootstrap, SomeStatus.UNREADY_ONLY);
        Assertions.assertThat(redundantBefore.get(key).depBound).isNull();
        redundantBefore = RedundantBefore.merge(redundantBefore, RedundantBefore.create(ranges, d.addFlag(Timestamp.Flag.SHARD_BOUND), SomeStatus.WITNESSED_SHARD_BOUND_ONLY));
        assertDepBound(d, redundantBefore.get(key));

        // until it has a higher bound of its own
        redundantBefore = RedundantBefore.merge(redundantBefore, RedundantBefore.create(ranges, e, SomeStatus.LOCALLY_APPLIED_ONLY));
        assertDepBound(d, redundantBefore.get(key));
        redundantBefore = RedundantBefore.merge(redundantBefore, RedundantBefore.create(ranges, e.addFlag(Timestamp.Flag.SHARD_BOUND), SomeStatus.SHARD_APPLIED_ONLY));
        assertDepBound(e, redundantBefore.get(key));
    }

    private static void assertDepBound(TxnId expect, RedundantBefore.Bounds bounds)
    {
        Assertions.assertThat(bounds.depBound).isNotNull();
        Assertions.assertThat(bounds.depBound.compareTo(expect)).describedAs("%s", bounds).isEqualTo(0);
        Assertions.assertThat(bounds.depBound.is(Timestamp.Flag.SHARD_BOUND)).isTrue();
    }

    static class Unmerged extends RedundantStatus
    {
        final int insertCounter;
        Unmerged(long encoded, int insertCounter)
        {
            super(encoded);
            this.insertCounter = insertCounter;
        }

        @Override
        public String toString()
        {
            return insertCounter + ":" + super.toString();
        }
    }

    static class CanonStatus
    {
        final List<Unmerged> unmerged;
        SomeStatus mergedLt, mergedLe;

        CanonStatus(List<Unmerged> unmerged, SomeStatus mergedLt, SomeStatus mergedLe)
        {
            this.unmerged = unmerged;
            this.mergedLt = mergedLt;
            this.mergedLe = mergedLe;
        }

        CanonStatus add(CanonStatus add)
        {
            List<Unmerged> unmerged = new ArrayList<>();
            unmerged.addAll(this.unmerged);
            unmerged.addAll(add.unmerged);
            SomeStatus lt = merge(filter(add.mergedLt, mergedLt), mergedLt);
            SomeStatus le = merge(filter(add.mergedLe, mergedLe), mergedLe);
            return new CanonStatus(unmerged, lt, le);
        }

        @Override
        public String toString()
        {
            return unmerged.toString();
        }
    }

    private static void test(RandomSource rs, int outerLoop, int innerLoop, int keyCount, int keyDomain, int epochDomain, int hlcDomain)
    {
        RoutingKey[] keys = new RoutingKey[keyCount];
        {
            BitSet used = new BitSet();
            for (int i = 0 ; i < keys.length ; ++i)
            {
                int v = rs.nextInt(1, keyDomain);
                while (used.get(v))
                    v = rs.nextInt(1, keyDomain);
                keys[i] = routing(v);
            }
        }

        IntSupplier epochSupplier = rs.uniformInts(1, 1 + epochDomain);
        IntSupplier hlcSupplier = rs.uniformInts(1, 1 + hlcDomain);
        Supplier<Property> picker = rs.randomWeightedPicker(Property.values());
        Supplier<TxnId> txnIdSupplier = () -> new TxnId(epochSupplier.getAsInt(), hlcSupplier.getAsInt(), Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, Node.Id.NONE);

        Object2ObjectHashMap<RoutingKey, TreeMap<TxnId, CanonStatus>> canon = new Object2ObjectHashMap<>();
        for (RoutingKey key : keys)
            canon.put(key, new TreeMap<>());

        RedundantBefore redundantBefore = RedundantBefore.EMPTY;
        for (int i = 0 ; i < outerLoop ; ++i)
        {
            int ignore = 0;
            for (int j = 0 ; j < innerLoop ; ++j)
            {
                SomeStatus status = RedundantStatus.oneSlow(picker.get());
                TxnId txnId = txnIdSupplier.get();
                if (status.is(Property.GC_BEFORE))
                    txnId = txnId.addFlag(Timestamp.Flag.SHARD_BOUND);

                RoutingKey key = keys[rs.nextInt(keys.length)];
                addCanon(txnId, status, canon.get(key));
                RedundantBefore prev = redundantBefore;
                redundantBefore = RedundantBefore.merge(redundantBefore, RedundantBefore.create(Ranges.of(key.asRange()), txnId, status));
                Assertions.assertThat(redundantBefore.isAtLeast(prev));
                ++ignore;
            }

            // query
            for (int j = 0; j < innerLoop * 10 ; ++j)
            {
                TxnId txnId = txnIdSupplier.get();
                RoutingKey key = keys[rs.nextInt(keys.length)];

                RedundantStatus canonStatus = toAll(getCanon(txnId, canon.get(key)));
                RedundantBefore.Bounds bounds = redundantBefore.get(key);
                RedundantStatus status = bounds == null ? RedundantStatus.NONE : bounds.getIgnoringOwnership(txnId, null);
                Assertions.assertThat(status).isEqualTo(canonStatus);
            }
        }
    }

    static void addCanon(TxnId txnId, SomeStatus status, TreeMap<TxnId, CanonStatus> map)
    {
        SomeStatus add;
        {
            Map.Entry<TxnId, CanonStatus> e = map.ceilingEntry(txnId);
            SomeStatus mergele, mergelt;
            if (e == null) mergele = mergelt = SomeStatus.NONE;
            else if (e.getKey().equals(txnId)) { mergele = e.getValue().mergedLe; mergelt = e.getValue().mergedLt; }
            else mergele = mergelt = e.getValue().mergedLt;
            SomeStatus le = merge(filter(le(status), mergele), mergele);
            SomeStatus lt = merge(filter(status, mergelt), mergelt);
            add = map.merge(txnId, new CanonStatus(Collections.singletonList(new Unmerged(status.encoded, map.size())), lt, le), CanonStatus::add).mergedLt;
        }

        for (Map.Entry<TxnId, CanonStatus> e : map.headMap(txnId, false).descendingMap().entrySet())
        {
            CanonStatus cur = e.getValue();
            if ((cur.mergedLe.encoded & add.encoded) == add.encoded)
                break;
            cur.mergedLe = merge(filter(add, cur.mergedLe), cur.mergedLe);
            if ((cur.mergedLt.encoded & add.encoded) == add.encoded)
                break;
            cur.mergedLt = merge(filter(add, cur.mergedLt), cur.mergedLt);
        }
    }

    private static SomeStatus getCanon(TxnId txnId, TreeMap<TxnId, CanonStatus> canon)
    {
        Map.Entry<TxnId, CanonStatus> e = canon.ceilingEntry(txnId);
        if (e == null) return SomeStatus.NONE;
        else if (e.getKey().equals(txnId)) return e.getValue().mergedLe;
        else return e.getValue().mergedLt;
    }

    private static SomeStatus merge(SomeStatus a, SomeStatus b)
    {
        return RedundantStatus.selectOrCreate(a.encoded | b.encoded, a, b);
    }

    private static SomeStatus filter(SomeStatus a, SomeStatus history)
    {
        if (history.is(UNREADY))
            return selectOrCreate((int) (a.encoded & UNREADY_MERGE_MASK), a, history);
        return a;
    }

    private static SomeStatus le(SomeStatus le)
    {
        int masked = (int) (le.encoded & ONLY_LE_MASK);
        return masked == le.encoded ? le : new SomeStatus(masked);
    }
}
