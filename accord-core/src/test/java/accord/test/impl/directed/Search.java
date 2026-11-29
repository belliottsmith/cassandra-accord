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

import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * A strategy for choosing the {@link Genome} of each successive run of the directed burn test.
 */
interface Search
{
    /**
     * @return the genome to run next
     */
    Genome next();

    /**
     * Record the outcome of a successful run of a genome returned by {@link #next}
     */
    void record(Genome genome, DirectedBurn.Result result);

    /**
     * Notified that a run of a genome returned by {@link #next} exceeded its budget (and so has no result)
     */
    default void exceededBudget(Genome genome) {}

    /**
     * @return a description of the search's state, for reporting (e.g. "; corpus 10")
     */
    default String describe()
    {
        return "";
    }

    /**
     * A fresh random genome for each run
     * @param features to record the features of each run (for comparing the novelty of each search's exploration)
     */
    static Search random(RandomSource seeds, ScenarioOptions options, FeatureCounts features)
    {
        return new Search()
        {
            @Override public Genome next()
            {
                return Genome.random(seeds.nextLong(), options);
            }
            @Override public void record(Genome genome, DirectedBurn.Result result) { features.record(result.features); }
        };
    }

    /**
     * A fresh random genome (the baseline), followed by {@code replays} runs of the baseline with between 1 and
     * {@code maxFlips} random {@link Flips} each, positioned within the baseline run
     * @param features to record the features of each run (for comparing the novelty of each search's exploration)
     */
    static Search explore(RandomSource seeds, ScenarioOptions options, int replays, int maxFlips, FeatureCounts features)
    {
        return new Search()
        {
            Genome baseline;
            DirectedBurn.Result baselineResult;
            RandomSource random;
            int remaining;

            @Override
            public Genome next()
            {
                if (baselineResult == null || remaining == 0)
                {
                    long seed = seeds.nextLong();
                    baseline = Genome.random(seed, options);
                    baselineResult = null;
                    random = new DefaultRandom(seed);
                    remaining = replays;
                    return baseline;
                }

                --remaining;
                return baseline.flip(Flips.random(random, baselineResult, maxFlips));
            }

            @Override
            public void record(Genome genome, DirectedBurn.Result result)
            {
                if (genome == baseline)
                    baselineResult = result;
                features.record(result.features);
            }

            @Override
            public void exceededBudget(Genome genome)
            {
                remaining = 0; // move on to a new baseline
            }
        };
    }
}
