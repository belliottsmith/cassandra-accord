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

import java.util.TreeSet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.Key;
import accord.burn.BurnTestBase;
import accord.impl.PrefixedIntHashKey;
import accord.impl.list.ListResult;
import accord.local.Node.Id;
import accord.primitives.Keys;

/** The bank oracle's checks on hand-made replies (Track R Part F): it must pass consistent reads and reject fractured ones */
public class BankOracleTest
{
    private static Keys keys(int n)
    {
        TreeSet<Key> keys = new TreeSet<>();
        for (int k = 0 ; k < n ; ++k) keys.add(PrefixedIntHashKey.key(0, k, BurnTestBase.hash(k)));
        return new Keys(keys);
    }

    /** a reply of op {@code op} that read {@code lists[k]} at account k (in the keys' order, as ListQuery reports them) */
    private static void reply(BankOracle oracle, int op, int[]... lists)
    {
        Keys keys = keys(lists.length);
        int[][] read = new int[lists.length][];
        for (int i = 0 ; i < keys.size() ; ++i)
            read[i] = lists[((PrefixedIntHashKey) keys.get(i)).key];
        oracle.onResult(op, new ListResult(ListResult.Status.Applied, new Id(-1), op, null, keys, keys, read, null));
    }

    @Test
    public void consistentAndFractured()
    {
        BankOracle oracle = new BankOracle(3);
        oracle.registerTransfer(0, new int[] { 0, 1 }, new int[] { 1, 1 });
        oracle.registerTransfer(1, new int[] { 0, 1, 2 }, new int[] { 2, 2, 1 });
        // (value 2 on account 2 is a list write: delta 0)
        reply(oracle, 5, new int[] { 1, 2 }, new int[] { 1, 2 }, new int[] { 1, 2 });
        reply(oracle, 6, new int[] { 1 }, new int[] { 1 }, new int[0]);
        reply(oracle, 7, new int[0], new int[0], new int[0]);
        oracle.check();

        reply(oracle, 8, new int[] { 1, 2 }, new int[] { 1 }, new int[] { 1 });
        Assertions.assertThrows(BankOracle.Violation.class, oracle::check);
    }
}
