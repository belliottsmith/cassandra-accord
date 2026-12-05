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

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import accord.utils.RandomSource;

/**
 * Feature-guided search over {@link Genome}s, in the manner of coverage-guided fuzzing.
 *
 * Each run is summarised by a set of features ({@link RunOutcome#features}, {@link FeatureCounts}): outcome features
 * per transaction and per pair of transactions, the protocol branches taken, the relative order of events, and
 * conjunctions of these. A run that exhibits any feature not previously seen joins the corpus. Each new run is either fresh
 * (a random genome), or a mutation of a corpus entry selected by the rarity of its features: either structural
 * ({@link Genome#mutate}), or overriding a single decision of the run ({@link Genome#flip}), preferring decisions
 * shortly before a rare feature was first observed.
 *
 * For the schedule director (plans/archive/REFACTOR_PLAN.md, stage 4), whose genomes are its configuration and a schedule of keyed
 * genes, a mutation is instead: of the schedule ({@link Genome#mutateSchedule}, by the operators of
 * {@link accord.test.impl.directed.schedule.Mutations}); of the configuration it uses ({@link Genome#mutateConfiguration});
 * or a crossover with another corpus entry ({@link Genome#crossover}).
 */
public class GuidedSearch implements Search
{
    static class Entry
    {
        final Genome genome;
        final long[] features;
        /** the decision at which each feature was first observed (for base features), or -1 (for conjunctions) */
        final long[] firstAt;
        /** whether each feature is rewarded (see {@link FeatureCounts#unrewarded}), or null if all are */
        final @Nullable boolean[] rewarded;
        final long startCalls, calls;
        /** the CPU time taken by the run */
        final long cpuNanos;
        int picks;

        boolean isRewarded(int i)
        {
            return rewarded == null || rewarded[i];
        }

        Entry(Genome genome, long[] features, long[] firstAt, @Nullable boolean[] rewarded, long startCalls, long calls, long cpuNanos)
        {
            this.genome = genome;
            this.features = features;
            this.firstAt = firstAt;
            this.rewarded = rewarded;
            this.startCalls = startCalls;
            this.calls = calls;
            this.cpuNanos = cpuNanos;
        }
    }

    final FeatureCounts counts;
    final ScenarioOptions options;
    final RandomSource random;
    final List<Entry> corpus = new ArrayList<>();
    float freshChance = 0.2f, flipChance = 0.4f;
    /** for the schedule director: the chance of a crossover with another entry, and of a configuration mutation (else a schedule mutation) */
    float crossoverChance = 0.15f, configurationChance = 0.1f;
    /** the longest lineage a crossover may produce (as a child's lineage nests its other parent's) */
    int maxLineage = 4000;
    /**
     * Whether to prefer entries that are cheap to run. This stabilises throughput (rare features are often found in
     * expensive runs, e.g. with many competing recoveries, whose mutations tend to be expensive), but in our first
     * measurements found discard-preaccept-deps less often (0/5 vs 2/5), as its reproductions are themselves costly
     */
    boolean costAware = false;
    int tournament = 4;
    int maxCorpus = 50_000;
    long runs, admitted;
    /** the mean CPU time per run, so that we may prefer to mutate cheaper entries */
    double meanCpuNanos;

    /**
     * @param counts counts the features of every run recorded
     */
    GuidedSearch(RandomSource random, ScenarioOptions options, FeatureCounts counts)
    {
        this.random = random;
        this.options = options;
        this.counts = counts;
    }

    /** genomes to run first (e.g. to seed the corpus), in order */
    final List<Genome> seeds = new ArrayList<>();

    @Override
    public Genome next()
    {
        if (!seeds.isEmpty())
            return seeds.remove(0);
        if (corpus.isEmpty() || random.decide(freshChance))
            return Genome.random(random.nextLong(), options);

        Entry parent = select();
        ++parent.picks;
        if (options.director == ScenarioOptions.DirectorKind.SCHEDULE)
            return nextScheduled(parent);
        if (parent.calls > parent.startCalls && random.decide(flipChance))
            return parent.genome.flip(flipPosition(parent), random.nextLong());
        return parent.genome.mutate(random.nextLong());
    }

    private Genome nextScheduled(Entry parent)
    {
        float r = random.nextFloat();
        long seed = random.nextLong();
        if (r < crossoverChance && corpus.size() > 1)
        {
            Entry other = select();
            if (other != parent && other.genome.keyCount == parent.genome.keyCount && parent.genome.lineage.length() + other.genome.lineage.length() < maxLineage)
            {
                ++other.picks;
                return parent.genome.crossover(other.genome, seed);
            }
        }
        if (r >= crossoverChance && r < crossoverChance + configurationChance)
            return parent.genome.mutateConfiguration(seed);
        return parent.genome.mutateSchedule(seed);
    }

    /**
     * Prefer to override a decision shortly before the first observation of the entry's rarest base feature
     */
    private long flipPosition(Entry parent)
    {
        long span = parent.calls - parent.startCalls;
        if (random.decide(0.5f))
            return parent.startCalls + random.nextLong(span);

        long rarest = Long.MAX_VALUE, at = -1;
        for (int i = 0 ; i < parent.features.length ; ++i)
        {
            if (parent.firstAt[i] < 0 || !parent.isRewarded(i)) continue;
            long count = counts.count(parent.features[i]);
            if (count < rarest) { rarest = count; at = parent.firstAt[i]; }
        }
        if (at <= parent.startCalls)
            return parent.startCalls + random.nextLong(span);
        long window = Math.max(1, Math.min(at - parent.startCalls, 16));
        return at - 1 - random.nextLong(window);
    }

    private Entry select()
    {
        Entry best = null;
        double bestScore = -1;
        for (int i = 0 ; i < tournament ; ++i)
        {
            Entry candidate = corpus.get(random.nextInt(corpus.size()));
            double score = score(candidate);
            if (score > bestScore) { best = candidate; bestScore = score; }
        }
        return best;
    }

    private double score(Entry entry)
    {
        long rarest = Long.MAX_VALUE;
        for (int i = 0 ; i < entry.features.length ; ++i)
        {
            if (entry.isRewarded(i))
                rarest = Math.min(rarest, counts.count(entry.features[i]));
        }
        // prefer entries that are cheap to mutate, as rare features are often found in expensive runs (e.g. with many
        // competing recoveries), and mutations of expensive runs tend to be expensive
        double cost = costAware ? Math.max(1, entry.cpuNanos / Math.max(1, meanCpuNanos)) : 1;
        return 1.0 / (rarest * Math.sqrt(1 + entry.picks) * cost);
    }

    @Override
    public void record(Genome genome, DirectedBurn.Result result)
    {
        ++runs;
        meanCpuNanos += (result.cpuNanos - meanCpuNanos) / Math.min(runs, 1000);
        FeatureCounts.Hashed features = counts.record(result.features);
        if (features.novel)
        {
            ++admitted;
            if (corpus.size() >= maxCorpus)
                corpus.remove(random.nextInt(corpus.size()));
            corpus.add(new Entry(genome, features.features, features.firstAt, features.rewarded, result.startCalls, result.calls, result.cpuNanos));
        }
    }

    @Override
    public String describe()
    {
        return "; corpus " + corpus.size();
    }
}
