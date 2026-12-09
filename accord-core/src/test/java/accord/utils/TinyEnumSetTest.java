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

package accord.utils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.primitives.Txn.Kind;
import accord.primitives.Txn.Kind.Kinds;
import accord.primitives.TxnId.FastPath;
import accord.primitives.TxnId.FastPaths;

/** equals and hashCode: by class and bits (equals was false for every subclass, even for an instance itself) */
public class TinyEnumSetTest
{
    @Test
    void equalsAndHashCode()
    {
        Kinds kinds = new Kinds(Kind.Read, Kind.Write);
        Assertions.assertEquals(kinds, kinds);
        Assertions.assertEquals(kinds, new Kinds(Kind.Write, Kind.Read));
        Assertions.assertEquals(kinds.hashCode(), new Kinds(Kind.Write, Kind.Read).hashCode());
        Assertions.assertNotEquals(kinds, new Kinds(Kind.Read));
        Assertions.assertNotEquals(kinds, null);

        // the same bits of a different set type are not equal
        FastPaths fastPaths = new FastPaths(FastPath.values()[0], FastPath.values()[1]);
        Kinds sameBits = new Kinds(fastPaths.bitset());
        Assertions.assertNotEquals(sameBits, fastPaths);
        Assertions.assertNotEquals(fastPaths, sameBits);
        Assertions.assertEquals(fastPaths, new FastPaths(FastPath.values()[1], FastPath.values()[0]));

        TinyEnumSet<Kind> base = new TinyEnumSet<>(Kind.Read, Kind.Write);
        Assertions.assertEquals(base, new TinyEnumSet<>(Kind.Write, Kind.Read));
        Assertions.assertNotEquals(base, kinds);
    }
}
