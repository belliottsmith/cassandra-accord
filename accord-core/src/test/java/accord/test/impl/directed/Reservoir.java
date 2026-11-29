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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.utils.RandomSource;

/**
 * Reservoir sampling, so that we may pick uniformly from a filtered collection without allocating.
 * Note that the random draws depend on the order of the items, so simulations remain deterministic.
 */
public final class Reservoir
{
    private Reservoir() {}

    /**
     * @return an item satisfying {@code filter} picked uniformly at random, or null if there is none
     */
    public static <T> @Nullable T sample(RandomSource random, Iterable<? extends T> items, Predicate<? super T> filter)
    {
        int count = 0;
        T pick = null;
        for (T item : items)
        {
            if (filter.test(item) && random.nextInt(++count) == 0)
                pick = item;
        }
        return pick;
    }

    /**
     * Pick a stratum (a distinct value of {@code stratum}) uniformly among those of the items satisfying
     * {@code filter}, then an item of that stratum uniformly. So no stratum is starved by a growing number of
     * items of another (e.g. one kind of awaited reply by another that is re-sent indefinitely).
     * @return an item satisfying {@code filter}, or null if there is none
     */
    public static <T> @Nullable T sampleStratified(RandomSource random, Iterable<? extends T> items, Predicate<? super T> filter, Function<? super T, ?> stratum)
    {
        Map<Object, Object[]> picks = new LinkedHashMap<>(); // stratum -> { pick, count }
        for (T item : items)
        {
            if (!filter.test(item))
                continue;
            Object[] pick = picks.computeIfAbsent(stratum.apply(item), ignore -> new Object[] { null, 0 });
            int count = (Integer) pick[1] + 1;
            pick[1] = count;
            if (random.nextInt(count) == 0)
                pick[0] = item;
        }
        if (picks.isEmpty())
            return null;
        int index = random.nextInt(picks.size());
        for (Object[] pick : picks.values())
        {
            if (index-- == 0)
                return (T) pick[0];
        }
        throw new IllegalStateException();
    }

    /**
     * @return a non-null item picked uniformly at random, or null if there is none
     */
    @SafeVarargs
    public static <T> @Nullable T sampleNonNull(RandomSource random, T ... items)
    {
        return sample(random, Arrays.asList(items), Objects::nonNull);
    }
}
