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
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import accord.api.ProtocolModifiers.Faults;
import accord.api.ProtocolModifiers.Faults.Fault;

/**
 * Where does harm fail to follow activation? A diagnosis (never a steering input) of the runs in which a configuration's
 * fault is activated but nothing is detected, run with {@code -Daccord.directed.latentDeps=true}:
 *  - latent missing dependencies at the end of the run ({@link ReplicaAgreement#latentMissingDeps}): harm an oracle
 *    misses only because the run ends with the dependency undecided;
 *  - continuations: each such run is replayed up to just after the fault's first activation, and the rest of the run
 *    redrawn ({@link accord.test.impl.directed.schedule.ScheduleDirector#redraw}) several times. If some prefixes
 *    detect under many continuations, harm depends on the order after activation, which a search that keeps a run's
 *    prefix and redraws its suffix (splitting) could exploit; if continuations detect no more often than fresh runs,
 *    what activated runs lack lies before activation, or in their structure.
 * Arms: {@code activation} (redraw just after the first activation), {@code start} (redraw from the run's first
 * decision: the same structure, with the order redrawn), {@code half} (redraw from a uniformly random call before the
 * activation).
 */
public class Splitting
{
    public static void main(String[] args)
    {
        List<String> configs = Contrast.HARD;
        int runs = 20000, branches = 20;
        List<String> arms = List.of("activation", "start");
        StringBuilder options = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-configs": configs = List.of(args[i + 1].split(",")); break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-branches": branches = Integer.parseInt(args[i + 1]); break;
                case "-arms": arms = List.of(args[i + 1].split(",")); break;
                default: options.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        for (String config : configs)
        {
            String own = FaultBench.config(config).options;
            ScenarioOptions scenarioOptions = ScenarioOptions.fromArgs(options + (own == null ? "" : " " + own) + " -director schedule");
            analyse(config, scenarioOptions, runs, branches, arms);
        }
    }

    static final class Arm
    {
        final String name;
        long branches, detections, mismatched, cpuNanos;
        int prefixesHit;
        final TreeMap<Integer, Integer> hitsPerPrefix = new TreeMap<>();
        final Map<String, Integer> outcomes = new TreeMap<>();
        final List<String> examples = new ArrayList<>();
        int unattributed;

        Arm(String name) { this.name = name; }
    }

    static void analyse(String config, ScenarioOptions options, int runs, int branches, List<String> armNames)
    {
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        long freshCpu = 0, activated = 0, freshDetections = 0, latentRuns = 0, passedActivated = 0;
        String latentExample = null;
        List<Arm> arms = new ArrayList<>();
        for (String name : armNames) arms.add(new Arm(name));
        for (int i = 0 ; i < runs ; ++i)
        {
            Genome genome = Genome.random(0x5eed0000L + i, options);
            long before = FaultBench.activations(cfg.faults);
            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            String outcome = FaultBench.outcome(genome, r);
            freshCpu += r.cpuNanos;
            if (FaultBench.activations(cfg.faults) == before)
                continue;
            ++activated;
            if (Contrast.detected(outcome)) { ++freshDetections; continue; }
            if (!outcome.equals("passed")) continue;
            ++passedActivated;
            if (r.stats.latentDeps > 0)
            {
                ++latentRuns;
                if (latentExample == null) latentExample = genome.lineage + ": " + r.stats.latentDepsExample;
            }
            long activatedAt = Long.MAX_VALUE;
            for (Fault fault : cfg.faults)
                activatedAt = Math.min(activatedAt, r.activatedAt.getOrDefault(fault.name(), Long.MAX_VALUE));
            if (activatedAt == Long.MAX_VALUE) continue;

            for (Arm arm : arms)
            {
                int hits = 0;
                for (int j = 0 ; j < branches ; ++j)
                {
                    long seed = 0x51177L * (i + 1) + 0x9E3779B97F4A7C15L * (j + 1) + arm.name.hashCode();
                    DirectedBurn.Result b = new DirectedBurn.Result();
                    b.hashDecisions = false;
                    switch (arm.name)
                    {
                        case "activation": b.redrawAt = activatedAt + 1; break;
                        case "start": b.redrawAt = 0; break;
                        case "half": b.redrawAt = r.startCalls + (long) (new accord.utils.DefaultRandom(seed).nextDouble() * (activatedAt + 1 - r.startCalls)); break;
                        default: throw new IllegalArgumentException(arm.name);
                    }
                    b.redrawSeed = seed;
                    long beforeBranch = FaultBench.activations(cfg.faults);
                    String branchOutcome = FaultBench.outcome(genome, b);
                    arm.cpuNanos += b.cpuNanos;
                    ++arm.branches;
                    arm.outcomes.merge(branchOutcome, 1, Integer::sum);
                    // the prefix is the same up to the activation (for the activation arm)
                    if (arm.name.equals("activation"))
                    {
                        long at = Long.MAX_VALUE;
                        for (Fault fault : cfg.faults)
                            at = Math.min(at, b.activatedAt.getOrDefault(fault.name(), Long.MAX_VALUE));
                        if (at != activatedAt) ++arm.mismatched;
                    }
                    if (Contrast.detected(branchOutcome))
                    {
                        ++hits;
                        ++arm.detections;
                        // attribution: the same branch without the faults must pass
                        Faults.unsafeSet(EnumSet.noneOf(Fault.class));
                        String faultFree;
                        try
                        {
                            DirectedBurn.Result c = new DirectedBurn.Result();
                            c.hashDecisions = false;
                            c.redrawAt = b.redrawAt;
                            c.redrawSeed = b.redrawSeed;
                            faultFree = FaultBench.outcome(genome, c);
                        }
                        finally { cfg.apply(); }
                        boolean attributed = faultFree.equals("passed") && FaultBench.activations(cfg.faults) > beforeBranch;
                        if (!attributed) ++arm.unattributed;
                        if (arm.examples.size() < 3)
                            arm.examples.add(genome.lineage + " redrawAt=" + b.redrawAt + " seed=" + b.redrawSeed + " " + branchOutcome + (attributed ? "" : " [unattributed: " + faultFree + "]"));
                    }
                }
                if (hits > 0) ++arm.prefixesHit;
                arm.hitsPerPrefix.merge(hits, 1, Integer::sum);
            }
        }

        double freshHours = freshCpu / 3.6e12;
        System.out.printf("SPLITTING %s: fresh %d runs (%.0fs cpu), activated %d, detected %d (%.1f/cpu-hour), activated-passed %d, latent missing deps in %d%s%n",
                          config, runs, freshCpu / 1e9, activated, freshDetections, freshDetections / freshHours, passedActivated, latentRuns,
                          latentExample == null ? "" : " (e.g. " + latentExample + ")");
        for (Arm arm : arms)
        {
            double hours = arm.cpuNanos / 3.6e12;
            System.out.printf("  arm %-10s branches %d (%.0fs cpu), detected %d (%.1f/cpu-hour, %.2e per branch), prefixes hit %d of %d, hits per prefix %s, prefix mismatches %d, unattributed %d, outcomes %s%n",
                              arm.name, arm.branches, arm.cpuNanos / 1e9, arm.detections, arm.detections / hours, arm.detections / (double) Math.max(1, arm.branches),
                              arm.prefixesHit, passedActivated, arm.hitsPerPrefix, arm.mismatched, arm.unattributed, arm.outcomes);
            for (String example : arm.examples)
                System.out.println("    e.g. " + example);
        }
        System.out.flush();
    }
}
