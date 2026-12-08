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

package accord.burn;

import java.util.EnumSet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.primitives.TxnId.FastPath;
import accord.primitives.TxnId.MediumPath;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * The random protocol setup's range (Track A R73, {@link BurnTestBase#FULL_RANDOM_SETUP}): by default it never enables
 * both privileged fast paths together nor permits every medium path (the legacy quirks, kept so that old seeds replay);
 * with the full setup both occur, and every legacy set still does
 */
public class RandomSetupTest
{
    @Test
    public void legacyAndFullRanges()
    {
        int n = 4000, allMedium = MediumPath.values().length;
        for (boolean full : new boolean[] { false, true })
        {
            RandomSource random = new DefaultRandom(0x5E7);
            int both = 0, one = 0, unoptimised = 0, everyMedium = 0, someMedium = 0;
            for (int i = 0 ; i < n ; ++i)
            {
                FastPath[] fast = BurnTestBase.randomFastPaths(random, full);
                MediumPath[] medium = BurnTestBase.randomMediumPaths(random, full);
                EnumSet<FastPath> set = EnumSet.noneOf(FastPath.class);
                for (FastPath f : fast) set.add(f);
                Assertions.assertTrue(set.contains(FastPath.Unoptimised));
                if (set.size() == 3) ++both; else if (set.size() == 2) ++one; else ++unoptimised;
                Assertions.assertTrue(medium.length >= 1);
                if (medium.length == allMedium) ++everyMedium; else ++someMedium;
            }
            Assertions.assertTrue(unoptimised > n / 5 && one > n / 5, full + ": " + unoptimised + " " + one);
            Assertions.assertTrue(someMedium > n / 5);
            if (full) { Assertions.assertTrue(both > n / 5, "both " + both); Assertions.assertTrue(everyMedium > 0, "every medium path"); }
            else { Assertions.assertEquals(0, both); Assertions.assertEquals(0, everyMedium); }
        }
    }
}
