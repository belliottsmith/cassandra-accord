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

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What do a fault's detecting runs have that generated runs rarely have? A diagnosis of the generator (never a
 * steering input): for each configuration, contrast the features of
 *  - positives: the schedule director's own detections recorded in bench directories (its own routes), each replayed
 *    (the minimal schedules of the Scenario reproducers were positions texts, retired with the positions model);
 *  - generated runs: fresh genomes as directed search draws them, split by whether the fault was activated.
 * A run's features are its outcome features (branch events, their orders, phases, quorum intersections, and with
 * arrival features the state of each transaction at each node's observations), what it had
 * ({@link accord.test.impl.directed.schedule.ScheduleDirector#describe}: privilege, coordinators' membership, votes,
 * crashes, where recoveries began, the director's stats), and the same with transactions relabelled by TxnId order
 * (TE: the earlier, TL: the later), so that routes with the roles exchanged compare alike.
 *
 * Reported per configuration: the features most positives share, ranked by their frequency among activated generated
 * runs (rarest first); and a funnel: activated generated runs, then those also having the rarest shared feature, and
 * so on, which shows where the generator falls short of composing what the positives have.
 */
public class Contrast
{
    static final List<String> HARD = List.of("discard-preaccept-deps", "medium-path-quorum", "fast-quorum-medium-path", "privileged-coord-wp",
                                             "recover-await-committed", "committed-no-wait", "propose-no-mark-unstable",
                                             "privileged-skip-earlier-wait", "recover-accept-skip-wait", "not-accept-precommitted");

    /** a feature table: interned features, and per run the set of their indices */
    static final class Runs
    {
        final String name;
        final List<Set<Integer>> runs = new ArrayList<>();

        Runs(String name)
        {
            this.name = name;
        }

        double frequency(int feature)
        {
            if (runs.isEmpty()) return Double.NaN;
            int n = 0;
            for (Set<Integer> run : runs) if (run.contains(feature)) ++n;
            return n / (double) runs.size();
        }
    }

    final Map<String, Integer> ids = new HashMap<>();
    final List<String> names = new ArrayList<>();

    /** if set (once the positives are in), only these features are kept for later runs: the report only ranks the
     *  positives' features, and interning every generated run's features exhausts the heap at 10,000 runs */
    Set<String> keep;

    int id(String feature)
    {
        return ids.computeIfAbsent(feature, f -> { names.add(f); return names.size() - 1; });
    }

    private static final Pattern T0 = Pattern.compile("\\bT0(?=[.:~@ =]|$)"), T1 = Pattern.compile("\\bT1(?=[.:~@ =]|$)");

    Set<accord.api.ProtocolModifiers.Faults.Fault> faults = Set.of();
    private static final Pattern NODE_COUNT = Pattern.compile(" x(1|2|3\\+)$");

    /**
     * the run's features, as ids (see the class comment): outcome features observed up to the first activation of the
     * configuration's faults prefixed "pre:" (the state in which the faulty branch was reached), those observed after it
     * "post:" (what followed), and what the run had ({@code describe}) "has:"
     */
    Set<Integer> features(DirectedBurn.Result result)
    {
        long activatedAt = Long.MAX_VALUE;
        for (accord.api.ProtocolModifiers.Faults.Fault fault : faults)
            activatedAt = Math.min(activatedAt, result.activatedAt.getOrDefault(fault.name(), Long.MAX_VALUE));
        Set<String> features = new HashSet<>();
        if (result.features == null) result.features = Map.of(); // (a run that failed before its report)
        for (Map.Entry<String, Long> e : result.features.entrySet())
        {
            String prefix = e.getValue() <= activatedAt ? "pre:" : "post:";
            features.add(prefix + e.getKey());
            // (the state at an observation at one or more nodes, as well as at exactly so many)
            Matcher count = NODE_COUNT.matcher(e.getKey());
            if (count.find()) features.add(prefix + count.replaceFirst(" x1+"));
        }
        if (result.director != null)
        {
            for (String f : result.director.describe())
            {
                // (isolation by any target alike: extracted schedules isolate nodes by id, which the generator never draws)
                if (f.startsWith("dir:isolate ")) f = "dir:isolate";
                features.add("has:" + f);
            }
        }
        // relabel by TxnId order, for two-transaction runs
        String order = null;
        for (String f : result.features.keySet())
            if (f.startsWith("T0~T1:") && f.substring(6).matches("[aAbB<=]+")) { order = f.substring(6); break; }
        Set<Integer> ids = new HashSet<>();
        for (String f : features)
            if (keep == null || keep.contains(f)) ids.add(id(f));
        if (order != null)
        {
            // (the order of timestamps, e.g. a<A<b<B: lower case are the TxnIds)
            boolean t0Earlier = order.indexOf('a') < order.indexOf('b');
            for (String f : features)
            {
                if (!f.contains("T0") && !f.contains("T1")) continue;
                String r = T0.matcher(f).replaceAll(t0Earlier ? "TE" : "TL");
                r = T1.matcher(r).replaceAll(t0Earlier ? "TL" : "TE");
                if (keep == null || keep.contains(r)) ids.add(id(r));
            }
        }
        return ids;
    }

    static boolean detected(String outcome)
    {
        return !outcome.equals("passed") && !outcome.equals("limit");
    }

    public static void main(String[] args) throws IOException
    {
        List<String> configs = HARD;
        int runs = 20000;
        File out = new File("/home/agent/projects/bench/contrast");
        List<File> bench = new ArrayList<>();
        StringBuilder options = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-configs": configs = List.of(args[i + 1].split(",")); break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-bench": for (String d : args[i + 1].split(",")) bench.add(new File(d)); break;
                case "-out": out = new File(args[i + 1]); break;
                default:
                    // scenario options for the generated runs (with the configuration's own, and the schedule director)
                    options.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        out.mkdirs();
        for (String config : configs)
        {
            try (PrintStream report = new PrintStream(new File(out, config + ".txt")))
            {
                String own = FaultBench.config(config).options;
                ScenarioOptions scenarioOptions = ScenarioOptions.fromArgs(options + (own == null ? "" : " " + own) + " -director schedule -arrival-features true");
                new Contrast().analyse(config, scenarioOptions, runs, bench, report);
            }
            System.out.println("CONTRAST " + config + " done");
        }
    }

    void analyse(String config, ScenarioOptions options, int runs, List<File> bench, PrintStream report) throws IOException
    {
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        faults = cfg.faults;
        Runs own = new Runs("own detections"), generated = new Runs("generated"), activated = new Runs("generated, activated");

        // positives from the schedule director's own detections
        Set<String> seen = new HashSet<>();
        for (File dir : bench)
        {
            File tsv = new File(dir, "trials.tsv");
            if (!tsv.exists()) continue;
            for (String line : Files.readAllLines(tsv.toPath()))
            {
                String[] cols = line.split("\t", -1);
                if (cols.length < 15 || !cols[0].equals(config) || cols[14].isEmpty() || !cols[14].contains("-director schedule")) continue;
                Matcher m = Pattern.compile("-config \\S+ (.*) -genome (\\S+)").matcher(ScenarioOptions.reproducerArgs(cols[14]));
                if (!m.find() || !seen.add(cols[14])) continue;
                Genome genome;
                // (positions reproducers are rejected as retired)
                try { genome = Genome.parse(m.group(2), ScenarioOptions.fromArgs(m.group(1) + " -arrival-features true")); }
                catch (IllegalArgumentException e) { continue; }
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                String outcome = FaultBench.outcome(genome, r);
                if (detected(outcome)) own.runs.add(features(r));
            }
        }

        // generated runs
        keep = new HashSet<>(names);
        for (int i = 0 ; i < runs ; ++i)
        {
            Genome genome = Genome.random(0x5eed0000L + i, options);
            long before = FaultBench.activations(cfg.faults);
            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            FaultBench.outcome(genome, r);
            Set<Integer> features = features(r);
            generated.runs.add(features);
            if (FaultBench.activations(cfg.faults) > before) activated.runs.add(features);
        }

        report.printf("CONTRAST %s: positives %d own detections; generated %d, activated %d%n",
                      config, own.runs.size(), generated.runs.size(), activated.runs.size());
        for (Runs positives : List.of(own))
        {
            if (positives.runs.size() < 1) continue;
            for (String kind : new String[] { "has:", "pre:", "post:" })
            {
                report.printf("%n== %s features shared by >= 80%% of %s (%d runs): frequency there | generated | activated; rarest among activated first%n",
                              kind, positives.name, positives.runs.size());
                List<Integer> shared = shared(positives, 0.8);
                shared.removeIf(f -> !names.get(f).startsWith(kind));
                shared.sort((a, b) -> Double.compare(activated.frequency(a), activated.frequency(b)));
                int shown = 0;
                for (int f : shared)
                {
                    if (shown++ >= 40) break;
                    report.printf("  %5.2f | %7.4f | %7.4f  %s%n", positives.frequency(f), generated.frequency(f), activated.frequency(f), names.get(f));
                }
                report.printf("  funnel (activated generated runs having the %s features shared by >= 90%%, rarest first):%n", kind);
                List<Integer> funnel = shared(positives, 0.9);
                funnel.removeIf(f -> !names.get(f).startsWith(kind));
                funnel(funnel, activated, positives, report);
            }
        }
    }

    List<Integer> shared(Runs positives, double threshold)
    {
        Map<Integer, Integer> counts = new HashMap<>();
        for (Set<Integer> run : positives.runs)
            for (int f : run) counts.merge(f, 1, Integer::sum);
        List<Integer> shared = new ArrayList<>();
        counts.forEach((f, n) -> { if (n >= threshold * positives.runs.size()) shared.add(f); });
        return shared;
    }

    /** greedily: of the remaining runs, the shared feature fewest of them have, until none is left to add or no run remains */
    void funnel(Collection<Integer> features, Runs runs, Runs positives, PrintStream report)
    {
        List<Set<Integer>> remaining = new ArrayList<>(runs.runs);
        Set<Integer> left = new HashSet<>(features);
        report.printf("  %7d  (activated)%n", remaining.size());
        for (int step = 0 ; step < 25 && !left.isEmpty() && !remaining.isEmpty() ; ++step)
        {
            int best = -1, bestCount = Integer.MAX_VALUE;
            for (int f : left)
            {
                int n = 0;
                for (Set<Integer> run : remaining) if (run.contains(f)) ++n;
                if (n < bestCount || (n == bestCount && names.get(f).compareTo(names.get(best)) < 0)) { best = f; bestCount = n; }
            }
            if (bestCount == remaining.size()) break;
            left.remove(best);
            int before = remaining.size();
            List<Set<Integer>> next = new ArrayList<>();
            for (Set<Integer> run : remaining) if (run.contains(best)) next.add(run);
            remaining = next;
            report.printf("  %7d  x%.4f  (positives %.2f)  %s%n", remaining.size(), remaining.size() / (double) before, positives.frequency(best), names.get(best));
        }
    }
}
