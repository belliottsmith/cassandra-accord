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

import java.util.LinkedHashMap;
import java.util.Map;

import accord.burn.SimulationException;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * A control check of the bank workload ({@code -bank}, Track R Part F): runs random genomes of a configuration
 * (default {@code control}, which avoids every known fault) for a CPU budget, and reports the failures (any is a
 * possible finding), the inconclusive runs (budget or liveness limits, as {@link FaultBench} skips them), and what
 * {@link BankOracle} examined. Usage: {@code BankCheck [-config control] [-seconds 900] [-seed S] [-liveness-detects B]
 * <scenario options, e.g. -bank 1 -keys 2-4 -director schedule>}
 */
public class BankCheck
{
    public static void main(String[] args)
    {
        String config = "control";
        double seconds = 900;
        long seed = 0xBA4CL;
        boolean livenessDetects = false;
        StringBuilder shared = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-seconds": seconds = Double.parseDouble(args[i + 1]); break;
                case "-seed": seed = Long.parseLong(args[i + 1]); break;
                case "-liveness-detects": livenessDetects = Boolean.parseBoolean(args[i + 1]); break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        ScenarioOptions options = ScenarioOptions.fromArgs(shared + (cfg.options == null ? "" : " " + cfg.options));
        System.out.printf("BANK options %s%n", options.toArgs().trim());
        RandomSource seeds = new DefaultRandom(seed);
        double start = CpuTime.seconds();
        int runs = 0, failures = 0, bankRuns = 0;
        Map<String, Integer> inconclusive = new LinkedHashMap<>();
        while (CpuTime.seconds() - start < seconds)
        {
            Genome genome = Genome.random(seeds.nextLong(), options);
            ++runs;
            if (genome.plans.stream().anyMatch(p -> p.bank != Genome.Bank.NONE)) ++bankRuns;
            DirectedBurn.Result result = new DirectedBurn.Result();
            result.hashDecisions = false;
            try
            {
                DirectedBurn.run(genome, result);
            }
            catch (Throwable t)
            {
                Throwable cause = t instanceof SimulationException && t.getCause() != null ? t.getCause() : t;
                if (FaultBench.isBudgetExceeded(cause) && !(livenessDetects && FaultBench.isLivenessFailure(cause)))
                {
                    inconclusive.merge(FaultBench.limitKind(cause), 1, Integer::sum);
                    continue;
                }
                ++failures;
                String message = String.valueOf(cause.getMessage());
                System.out.printf("BANK FAILURE %s %s: %s%n", cause.getClass().getSimpleName(), DirectedBurn.commandLine(config, genome),
                                  message.length() > 400 ? message.substring(0, 400) : message);
            }
        }
        System.out.printf("BANK %s: %d runs (%d with bank operations), %d failures, inconclusive %s, %.0f CPU-s; oracle: %s%n",
                          config, runs, bankRuns, failures, inconclusive, CpuTime.seconds() - start, BankOracle.stats());
        System.exit(0);
    }
}
