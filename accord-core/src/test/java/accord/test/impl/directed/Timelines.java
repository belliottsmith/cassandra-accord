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

import accord.test.impl.directed.schedule.TimelineStats;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.utils.Invariants.illegalArgument;

/**
 * Measures the ordering biases of the director over many random genomes (plans/archive/REFACTOR_PLAN.md, stage 0), by recording
 * each run's timeline ({@link accord.test.impl.directed.schedule.Rounds}) and aggregating them
 * ({@link TimelineStats}). Usage (from {@code accord-core}, quiet logging advised):
 * <pre>
 *   java -cp $CP -Dlogback.configurationFile=directed-bench-logback.xml accord.test.impl.directed.Timelines \
 *        -config control -runs 20000 -loop-seed 51 [-min-fraction 0.02] [-top 40] [-pairs regex]... [scenario options]
 * </pre>
 * {@code -pairs} reports every pair whose key matches (in a tenth as many runs as {@code -min-fraction} requires).
 * A configuration's own scenario options (e.g. the epoch configs') are applied before those given.
 */
public class Timelines
{
    public static void main(String[] args)
    {
        String config = "control";
        int runs = 10_000, top = 40;
        long loopSeed = 51;
        double minFraction = 0.02;
        List<String> matching = new ArrayList<>();
        List<String> scenarioArgs = new ArrayList<>();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-loop-seed": loopSeed = Long.parseLong(args[i + 1]); break;
                case "-min-fraction": minFraction = Double.parseDouble(args[i + 1]); break;
                case "-top": top = Integer.parseInt(args[i + 1]); break;
                case "-pairs": matching.add(args[i + 1]); break;
                default: scenarioArgs.add(args[i]); scenarioArgs.add(args[i + 1]);
            }
        }

        FaultBench.Config bench = FaultBench.config(config);
        bench.apply();
        ScenarioOptions options = new ScenarioOptions();
        List<String> all = new ArrayList<>();
        if (!bench.options.trim().isEmpty())
            all.addAll(List.of(bench.options.trim().split(" +")));
        all.addAll(scenarioArgs);
        for (int i = 0 ; i < all.size() ; i += 2)
        {
            if (!options.parse(all.get(i), all.get(i + 1)))
                throw illegalArgument("Invalid option: " + all.get(i));
        }
        options.resolve();

        RandomSource seeds = new DefaultRandom(loopSeed);
        TimelineStats stats = new TimelineStats();
        int failures = 0;
        java.util.Map<String, Long> directorStats = new java.util.TreeMap<>();
        java.util.Map<String, Integer> runsWith = new java.util.TreeMap<>();
        long startNanos = CpuTime.nanos();
        for (int run = 0 ; run < runs ; ++run)
        {
            Genome genome = Genome.random(seeds.nextLong(), options);
            DirectedBurn.Result result = new DirectedBurn.Result();
            result.recordParts = true;
            result.hashDecisions = false;
            try
            {
                DirectedBurn.run(genome, result);
            }
            catch (Throwable t)
            {
                ++failures;
            }
            if (result.parts != null)
                stats.add(result.parts);
            if (result.director != null)
            {
                for (java.util.Map.Entry<String, Integer> e : result.director.stats().entrySet())
                {
                    directorStats.merge(e.getKey(), (long) e.getValue(), Long::sum);
                    if (e.getValue() > 0) runsWith.merge(e.getKey(), 1, Integer::sum);
                }
            }
        }
        System.out.printf("config %s, options %s, %d runs (%d failed or inconclusive) in %.1fs cpu%n", config, options.toArgs(), runs, failures, (CpuTime.nanos() - startNanos) / 1e9);
        if (!directorStats.isEmpty())
        {
            System.out.println("schedule director (total, runs with any):");
            for (java.util.Map.Entry<String, Long> e : directorStats.entrySet())
                System.out.printf("  %-28s %9d %6d%n", e.getKey(), e.getValue(), runsWith.getOrDefault(e.getKey(), 0));
        }
        stats.report(System.out, minFraction, top);
        for (String pattern : matching)
            stats.reportMatching(System.out, java.util.regex.Pattern.compile(pattern), Math.max(1, (int) (runs * minFraction / 10)));
    }
}
