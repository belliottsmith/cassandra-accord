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

import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * Overrides the director's decision at specific calls (see {@link DirectedSimulation.Perturber}), choosing an
 * alternative of a different category using the seed associated with the call (see {@link Perturbations}).
 * Since simulations are deterministic, flips are reproducible (but only for a fixed harness version).
 */
public class Flips implements DirectedSimulation.Perturber
{
    /** call -> seed */
    final TreeMap<Long, Long> flips;

    Flips(Map<Long, Long> flips)
    {
        this.flips = new TreeMap<>(flips);
    }

    /**
     * Parse flips formatted as by {@link #toString}, e.g. {@code "12:345,67:890"}
     */
    static Flips parse(String spec)
    {
        TreeMap<Long, Long> flips = new TreeMap<>();
        for (String flip : spec.split(","))
        {
            String[] parts = flip.split(":");
            flips.put(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
        }
        return new Flips(flips);
    }

    /**
     * Between 1 and {@code maxFlips} random flips, positioned within the main phase (i.e. after startup) of a
     * baseline run (though a run's length may differ once flipped)
     */
    static Flips random(RandomSource random, DirectedBurn.Result baseline, int maxFlips)
    {
        TreeMap<Long, Long> flips = new TreeMap<>();
        long span = Math.max(1, baseline.calls - baseline.startCalls);
        int flipCount = (int) Math.min(1 + random.nextInt(maxFlips), span); // there may be fewer positions than flips
        while (flips.size() < flipCount)
            flips.put(baseline.startCalls + random.nextLong(span), random.nextLong());
        return new Flips(flips);
    }

    @Override
    public Decision perturb(long call, Decision original, Choices choices)
    {
        Long seed = flips.get(call);
        if (seed == null)
            return null;
        return Perturbations.alternative(new DefaultRandom(seed), original, choices);
    }

    @Override
    public String toString()
    {
        return flips.entrySet().stream().map(e -> e.getKey() + ":" + e.getValue()).collect(Collectors.joining(","));
    }
}
