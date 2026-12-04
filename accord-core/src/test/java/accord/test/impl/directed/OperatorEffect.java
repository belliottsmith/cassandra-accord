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

import accord.test.impl.directed.schedule.Mutations;
import accord.test.impl.directed.schedule.Schedule;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.utils.RandomSource.mixSeed;

/**
 * Measurement only (Track R's simplification review): for random genomes at the schedule director's defaults, apply
 * each mutation operator once (as {@link Genome#mutateSchedule} does) and report how often the child's
 * behaviour (as {@link FeatureCoverage#behaviour} hashes it) differs from its parent's; then the same for whole
 * {@link Genome#mutateSchedule} calls. An operator whose children never differ edits only genes no engine reads.
 *
 * {@link OperatorEffectTest} runs it at 1 and 2 keys: an operator enabled at the defaults must change some child,
 * unless it is listed in {@link #INERT} (genes no engine reads, kept until the re-baselining, R-simplify.md P1), and
 * a listed one must stay (nearly) inert.
 *
 * Usage: OperatorEffect [-config control] [-genomes 40] [-tries 3] [-seed 1] [scenario options...]; prints
 * {@code OPERATOR <name> <weight> <applied> <changed> [inert]} per operator, then {@code MUTATE <applied> <changed>}
 */
public class OperatorEffect
{
    /**
     * the operators enabled at the defaults that edit only genes no engine reads (R-simplify.md section 0 and P1),
     * with the genes they edit; kept because the generator's stream and recorded genomes depend on them, until the
     * deliberate re-baselining. The positions operators move flow and fault positions, which the levels engine reads
     * only through a heal's delay (HEAL_EVENTS round events after its fault), so they may change a child rarely
     * ({@link #INERT_TOLERANCE})
     */
    public static final Map<Mutations.Operator, String> INERT = new LinkedHashMap<>();
    static
    {
    }
    /** the largest share of a listed operator's children that may differ from their parent */
    public static final double INERT_TOLERANCE = 0.02;

    /**
     * @return per operator {weight at the scenario's options, applied, changed}, and for whole
     *         {@link Genome#mutateSchedule} calls {0, applied, changed} under the key "MUTATE"
     */
    public static Map<String, double[]> measure(String config, ScenarioOptions scenario, int genomes, int tries, long seed)
    {
        FaultBench.config(config).apply();
        RandomSource seeds = new DefaultRandom(seed);
        List<Genome> parents = new ArrayList<>();
        List<String> base = new ArrayList<>();
        for (int i = 0 ; i < genomes ; ++i)
        {
            Genome g = Genome.random(seeds.nextLong(), scenario);
            parents.add(g);
            base.add(FeatureCoverage.behaviour(g));
        }
        float[] weights = Mutations.weights(scenario.scheduleOptions());
        Map<String, double[]> out = new LinkedHashMap<>();
        for (Mutations.Operator op : Mutations.Operator.values())
        {
            int applied = 0, changed = 0;
            for (int i = 0 ; i < genomes ; ++i)
            {
                Genome parent = parents.get(i);
                for (int t = 0 ; t < tries ; ++t)
                {
                    Genome child = parent.copy(parent.lineage + "/op" + op + t);
                    Schedule s = parent.schedule();
                    RandomSource random = new DefaultRandom(mixSeed(op.ordinal() * 1000003L + i * 101 + t));
                    Schedule.Options options = s.options(scenario.scheduleOptions());
                    Genome.electorateEntriesRead(parent, s, options);
                    if (!Mutations.apply(op, s, random, parent.plans.size(), options)) continue;
                    child.schedule = s;
                    child.flips.clear();
                    child.redraws.clear();
                    ++applied;
                    if (!FeatureCoverage.behaviour(child).equals(base.get(i))) ++changed;
                }
            }
            out.put(op.name(), new double[] { weights[op.ordinal()], applied, changed });
        }
        int applied = 0, changed = 0;
        for (int i = 0 ; i < genomes ; ++i)
        {
            for (int t = 0 ; t < tries ; ++t)
            {
                Genome child = parents.get(i).mutateSchedule(mixSeed(i * 7919L + t));
                ++applied;
                if (!FeatureCoverage.behaviour(child).equals(base.get(i))) ++changed;
            }
        }
        out.put("MUTATE", new double[] { 0, applied, changed });
        return out;
    }

    public static void main(String[] args)
    {
        String config = "control";
        int genomes = 40, tries = 3;
        long seed = 1;
        StringBuilder rest = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-genomes": genomes = Integer.parseInt(args[i + 1]); break;
                case "-tries": tries = Integer.parseInt(args[i + 1]); break;
                case "-seed": seed = Long.parseLong(args[i + 1]); break;
                default: rest.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        String opts = rest.length() == 0 ? Fingerprint.NARROW + " -director schedule" : rest.substring(1);
        ScenarioOptions scenario = ScenarioOptions.fromArgs(opts);
        if (System.getProperty("print") != null)
        {
            FaultBench.config(config).apply();
            System.out.println(Genome.random(Long.getLong("print"), scenario).schedule().toText());
            return;
        }
        for (Map.Entry<String, double[]> e : measure(config, scenario, genomes, tries, seed).entrySet())
        {
            double[] r = e.getValue();
            if (e.getKey().equals("MUTATE")) System.out.printf("MUTATE %d %d%n", (int) r[1], (int) r[2]);
            else System.out.printf("OPERATOR %s %s %d %d%s%n", e.getKey(), (float) r[0], (int) r[1], (int) r[2],
                                   INERT.containsKey(Mutations.Operator.valueOf(e.getKey())) ? " inert" : "");
        }
        System.exit(0);
    }
}
