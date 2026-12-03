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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * (measurement, Track A R46) Per fault configuration and schedule-parameter arm, over the same fresh genomes (seeds
 * {@code seed + i}): the share of runs that activate the configuration's faults, that fail (any non-passed outcome),
 * and that fail after activating. A diagnosis of the generator for reading ablations (how often a mechanism reaches a
 * fault's switch, and how often that harms), never a steering input. Usage: {@code ActivationRates -configs a,b -arms
 * "A=params|B=params[;scenario args]" -runs N [-failures true] [shared ScenarioOptions args]}; per configuration the arms run interleaved
 * per seed. {@code -failures true} prints each failing run (seed, outcome) with its attribution (the same genome passes
 * without the faults: {@link FaultBench#unattributed}); measurement only, the counts are unchanged.
 */
public final class ActivationRates
{
    public static void main(String[] args) throws Exception
    {
        String configs = null, armsText = "base=";
        boolean failures = false;
        int runs = 1000;
        long seed = 0x5EED0000L;
        StringBuilder shared = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-configs": configs = args[i + 1]; break;
                case "-arms": armsText = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-seed": seed = Long.decode(args[i + 1]); break;
                case "-failures": failures = Boolean.parseBoolean(args[i + 1]); break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        Map<String, String> arms = new LinkedHashMap<>();
        for (String spec : armsText.split("\\|"))
        {
            int eq = spec.indexOf('=');
            arms.put(eq < 0 ? spec : spec.substring(0, eq), eq < 0 ? "" : spec.substring(eq + 1).trim());
        }
        System.out.printf("ACTIVATION-RATES shared%s, %d runs per config and arm, seed 0x%X%n", shared, runs, seed);
        for (String name : configs.split(","))
        {
            FaultBench.Config cfg = FaultBench.config(name);
            List<ScenarioOptions> options = new ArrayList<>();
            for (String spec : arms.values())
            {
                // (an arm may add scenario options after a ';', e.g. "B=params;-blind-writes 0.5": Track A R52)
                int semi = spec.indexOf(';');
                String params = semi < 0 ? spec : spec.substring(0, semi).trim(), extra = semi < 0 ? "" : " " + spec.substring(semi + 1).trim();
                options.add(ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options) + extra + " -director schedule" + (params.isEmpty() ? "" : " -schedule-params " + params)));
            }
            long[][] n = new long[arms.size()][4];
            List<String> armNames = new ArrayList<>(arms.keySet());
            double[] cpu = new double[arms.size()];
            for (int i = 0 ; i < runs ; ++i)
            {
                cfg.apply();
                for (int a = 0 ; a < options.size() ; ++a)
                {
                    Genome genome = Genome.random(seed + i, options.get(a));
                    DirectedBurn.Result r = new DirectedBurn.Result();
                    r.hashDecisions = false;
                    long before = FaultBench.activations(cfg.faults);
                    String outcome = FaultBench.outcome(genome, r);
                    boolean activated = FaultBench.activations(cfg.faults) > before, failed = !"passed".equals(outcome);
                    n[a][0]++;
                    if (activated) n[a][1]++;
                    if (failed) n[a][2]++;
                    if (activated && failed) n[a][3]++;
                    if (failed && failures)
                    {
                        // (Track BC, proxy validation) each failing run: its seed, outcome, and attribution (FaultBench.unattributed: the same genome without the faults)
                        String why = FaultBench.unattributed(cfg, genome, before);
                        System.out.printf("FAIL %s %s seed 0x%X activated %s outcome %s attributed %s%n", name, armNames.get(a), seed + i, activated, outcome,
                                          why == null ? "yes" : "no (" + why + ")");
                    }
                    cpu[a] += r.cpuNanos / 1e9;
                }
            }
            int a = 0;
            for (String arm : arms.keySet())
            {
                long[] c = n[a];
                System.out.printf("  %-28s %-8s runs %6d  activated %6.4f  failed %8.6f  failed|activated %7.5f  runs/s %6.0f%n",
                                  name, arm, c[0], c[1] / (double) c[0], c[2] / (double) c[0], c[1] == 0 ? 0 : c[3] / (double) c[1], c[0] / Math.max(1e-9, cpu[a]));
                ++a;
            }
        }
    }
}
