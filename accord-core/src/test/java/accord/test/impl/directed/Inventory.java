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
import java.util.Map;
import java.util.TreeMap;

/**
 * Which of the schedule director's mechanisms do runs actually use? For each arm (a set of scenario options), runs
 * fresh genomes of a configuration and reports, per gene drawn in the schedule and per kind of event the director
 * enacted (its stats and run description), the fraction of runs that have it and its mean count where present.
 *
 *   Inventory -config control -runs 5000 -arms "<options>|<options>|..." [scenario options shared by all arms]
 */
public class Inventory
{
    public static void main(String[] args)
    {
        String config = "control";
        int runs = 5000;
        List<String> arms = new ArrayList<>(List.of(""));
        StringBuilder shared = new StringBuilder();
        int warmup = 0;
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-arms": arms = List.of(args[i + 1].split("\\|", -1)); break;
                case "-warmup": warmup = Integer.parseInt(args[i + 1]); break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        warmUp(shared.toString(), cfg, arms, warmup);
        for (String arm : arms)
        {
            String armOptions = arm.trim();
            ScenarioOptions options = ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule " + armOptions);
            Map<String, int[]> counts = new TreeMap<>(); // key -> {runs with it, total}
            long cpu = 0;
            int twoTxn = 0;
            for (int i = 0 ; i < runs ; ++i)
            {
                Genome genome = Genome.random(0x1A7E0000L + i, options);
                if (genome.plans.size() > 1) ++twoTxn;
                String text = genome.schedule().toText();
                Map<String, Integer> genes = new TreeMap<>();
                for (String line : text.split("\n"))
                {
                    String l = line.trim();
                    if (l.isEmpty()) continue;
                    String head = l.split("\\s+")[0];
                    if (!head.equals("flow") && !head.equals("slot")) genes.merge("gene: " + head, 1, Integer::sum);
                    for (String token : l.split("\\s+"))
                    {
                        int eq = token.indexOf('=');
                        String key = eq < 0 ? token : token.substring(0, eq);
                        switch (key)
                        {
                            case "early": if (!head.equals("flow")) break;
                            case "probe": case "lateReply": case "scatter":
                            case "startRole": case "crash":
                                genes.merge("gene: " + key, 1, Integer::sum);
                        }
                        if (head.equals("slot") && key.equals("fate") && !token.endsWith("DELIVER") && !l.contains("shape=ALL"))
                            genes.merge("gene: late fate " + token.substring(eq + 1), 1, Integer::sum);
                    }
                    if (head.equals("flow")) genes.merge("gene: flow " + l.split("\\s+")[1].replaceAll("T\\d+\\.", "").replaceAll("\\d+$", "k"), 1, Integer::sum);
                }
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                String outcome = FaultBench.outcome(genome, r);
                cpu += r.cpuNanos;
                Map<String, Integer> seen = new TreeMap<>(genes);
                if (!outcome.equals("passed")) seen.merge("outcome: " + outcome, 1, Integer::sum);
                seen.merge("run: decisions", r.decisions, Integer::sum);
                if (r.stats.deferredData > 0) seen.merge("run: deferred data checks", (int) r.stats.deferredData, Integer::sum);
                if (r.stats.deferredUnanchored > 0) seen.merge("run: deferred data checks unanchored", (int) r.stats.deferredUnanchored, Integer::sum);
                if (r.parts != null) seen.merge("run: rounds", r.parts.rounds.size(), Integer::sum);
                if (r.director != null)
                {
                    for (Map.Entry<String, Integer> e : r.director.stats().entrySet())
                        if (e.getValue() > 0) seen.merge("did: " + normalise(e.getKey()), e.getValue(), Integer::sum);
                    for (String f : r.director.describe())
                        if (f.contains(":crashed") || f.contains("REC") && (f.endsWith(":FIRST:begun") || f.endsWith("not-started")))
                            seen.merge("run: " + f.replaceAll("^T\\d+\\.", ""), 1, Integer::sum);
                }
                for (Map.Entry<String, Integer> e : seen.entrySet())
                {
                    int[] c = counts.computeIfAbsent(e.getKey(), k -> new int[2]);
                    ++c[0];
                    c[1] += e.getValue();
                }
            }
            System.out.printf("%nINVENTORY %s [%s]: %d runs (%d with 2+ transactions), %.1f runs/s%n", config, arm.trim(), runs, twoTxn, runs / (cpu / 1e9));
            for (Map.Entry<String, int[]> e : counts.entrySet())
                System.out.printf("  %6.1f%%  mean %6.2f  %s%n", 100.0 * e.getValue()[0] / runs, e.getValue()[1] / (double) e.getValue()[0], e.getKey());
        }
    }

    /** a director stat's mechanism: decision categories without how they were reached (schedule, pull forward, blend) */
    static String normalise(String key)
    {
        return key.replaceFirst("^(schedule|pull forward|blend) ?", "").replaceFirst("^$", "deliver");
    }

    /**
     * Run {@code runs} genomes per arm (seeds apart from the measured ones), alternating the arms, and discard them:
     * so that the first measured arm does not run in a cold JVM (JIT), which biased runs/s and per-CPU-hour
     * comparisons towards later arms by about 16% (bench/A-gaps/g3-qarev-k1.txt)
     */
    static void warmUp(String shared, FaultBench.Config cfg, List<String> arms, int runs)
    {
        if (runs <= 0) return;
        List<ScenarioOptions> options = new java.util.ArrayList<>();
        for (String arm : arms)
            options.add(ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule " + arm.trim()));
        for (int i = 0 ; i < runs ; ++i)
            for (ScenarioOptions o : options)
            {
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                FaultBench.outcome(Genome.random(0x3A7E0000L + i, o), r);
            }
    }
}
