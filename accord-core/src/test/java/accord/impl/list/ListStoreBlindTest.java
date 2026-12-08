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

package accord.impl.list;

import java.util.Arrays;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.local.Node;
import accord.primitives.Timestamp;
import accord.utils.Timestamped;

/**
 * (Track A R69; BC's Request 27) blind appends are timestamped elements merged by union: a joining replica's local
 * append and an earlier write's fetched value commute, in either order, and reapplying is a no-op.
 */
public class ListStoreBlindTest
{
    static Timestamp ts(long epoch, long hlc)
    {
        return Timestamp.fromValues(epoch, hlc, new Node.Id(1));
    }

    static Timestamped<int[]> full(Timestamp at, int ... data)
    {
        return new Timestamped<>(at, data, Arrays::toString);
    }

    static Timestamped<int[]> merge(Timestamped<int[]> a, Timestamped<int[]> b)
    {
        return ListStore.merge(a, b);
    }

    static void assertValue(Timestamped<int[]> v, Timestamp at, int ... data)
    {
        Assertions.assertArrayEquals(data, v.data, () -> Arrays.toString(v.data));
        Assertions.assertEquals(at, v.timestamp);
    }

    @Test
    public void fetchAfterLocalAppendCommutes()
    {
        Timestamp w1 = ts(1, 100), w2 = ts(2, 12930), w3 = ts(2, 13000);
        Timestamped<int[]> fetched = full(w1, 1);
        // the joining replica appends first, then merges the earlier write's fetched value (the artefact's order)
        Timestamped<int[]> local = merge(merge(ListStore.EMPTY, ListStore.BlindValue.append(w2, 2)), fetched);
        assertValue(local, w2, 1, 2);
        // an old replica: the fetched (or applied) value first, then the append
        assertValue(merge(fetched, ListStore.BlindValue.append(w2, 2)), w2, 1, 2);
        // a later append, then a value fetched from a replica that already holds the first append
        Timestamped<int[]> two = merge(merge(ListStore.BlindValue.append(w3, 3), ListStore.BlindValue.append(w2, 2)), fetched);
        assertValue(two, w3, 1, 2, 3);
        assertValue(merge(two, local), w3, 1, 2, 3);
        // reapplying an append is a no-op
        assertValue(merge(two, ListStore.BlindValue.append(w2, 2)), w3, 1, 2, 3);
    }

    @Test
    public void fullWritesSupersedeEarlierAppends()
    {
        Timestamp w1 = ts(1, 100), w2 = ts(1, 200), w3 = ts(1, 300), w4 = ts(1, 400);
        Timestamped<int[]> v = merge(full(w1, 1), ListStore.BlindValue.append(w2, 2));
        // a read-modify-write at w3 read [1, 2] and wrote its whole list
        v = merge(v, full(w3, 1, 2, 3));
        Assertions.assertFalse(ListStore.hasBlindAppends(v));
        assertValue(v, w3, 1, 2, 3);
        v = merge(v, ListStore.BlindValue.append(w4, 4));
        assertValue(v, w4, 1, 2, 3, 4);
        // a fetched value holding the same history merges to the same value
        assertValue(merge(v, full(w3, 1, 2, 3)), w4, 1, 2, 3, 4);
        Assertions.assertArrayEquals(new int[] { 4 }, ListStore.blindAppendValues(v));
        Assertions.assertArrayEquals(new Timestamp[] { w4 }, ListStore.blindAppendAts(v));
        assertValue(ListStore.blindBase(v), w3, 1, 2, 3);
    }

    @Test
    public void plainValuesUnchanged()
    {
        Timestamp w1 = ts(1, 100), w2 = ts(1, 200);
        Timestamped<int[]> a = full(w1, 1), b = full(w2, 1, 2);
        Assertions.assertSame(b, merge(a, b));
        Assertions.assertSame(b, merge(b, a));
    }
}
