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

import static accord.utils.RandomSource.mixSeed;

/**
 * Throughput and behaviour of a fixed corpus of fresh genomes, to compare builds (e.g. a behaviour-preserving speed-up):
 * prints the runs per CPU-second of the runs themselves (each run's own CPU time, so other processes on the machine
 * matter less), after a warm-up, and (with {@code -hash true}) a hash of every run's decisions and outcome, which two
 * builds that behave the same print identically.
 *
 *   ThroughputCheck -config control -warmup 2000 -runs 4000 -seed 1 [-hash true] [scenario options]
 */
public class ThroughputCheck
{
    public static void main(String[] args)
    {
        String config = "control";
        int warmup = 2000, runs = 4000;
        long seed = 1;
        boolean hash = false, print = false;
        StringBuilder options = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-warmup": warmup = Integer.parseInt(args[i + 1]); break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-seed": seed = Long.parseLong(args[i + 1]); break;
                case "-hash": hash = Boolean.parseBoolean(args[i + 1]); break;
                case "-print": print = Boolean.parseBoolean(args[i + 1]); break;
                default: options.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        ScenarioOptions scenario = ScenarioOptions.fromArgs(options + (cfg.options == null ? "" : " " + cfg.options));
        for (int i = 0 ; i < warmup ; ++i)
            run(Genome.random(mixSeed((seed ^ 0x5eedL) * 1000003L + i), scenario), false);
        long cpu = 0, combined = 0;
        Map<String, Integer> outcomes = new TreeMap<>();
        for (int i = 0 ; i < runs ; ++i)
        {
            DirectedBurn.Result r = run(Genome.random(mixSeed(seed * 1000003L + i), scenario), hash);
            cpu += r.cpuNanos;
            outcomes.merge(r.signature == null ? "-" : "ok", 1, Integer::sum);
            if (hash)
                combined = combined * 31 + r.decisionHash * 17L + r.actionHash;
            if (print)
                System.out.printf("RUN %d %08x %08x%n", i, r.decisionHash, r.actionHash);
        }
        System.out.printf("THROUGHPUT %s [%s]: %d runs, %.1f runs/cpu-s%s%n", config, options.toString().trim(), runs, runs / (cpu / 1e9),
                          hash ? String.format(" hash %016x", combined) : "");
    }

    private static DirectedBurn.Result run(Genome genome, boolean hash)
    {
        DirectedBurn.Result r = new DirectedBurn.Result();
        r.hashDecisions = hash;
        FaultBench.outcome(genome, r);
        return r;
    }
}
