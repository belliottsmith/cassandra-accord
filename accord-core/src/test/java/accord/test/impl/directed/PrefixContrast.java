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
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import accord.api.ProtocolModifiers.Faults.Fault;

/**
 * What distinguishes the states in which a fault's branch does harm from those in which it does not? A diagnosis
 * (never steering) after {@link Splitting} found harm decided by the state at the first activation. Run with
 * {@code -Daccord.directed.activationState=true}: for each configuration, fresh runs as {@link Contrast} draws them
 * whose fault is activated are labelled by their prefix:
 *  - good: the run detects, or one of {@code -branches} continuations redrawn just after the first activation does;
 *    also the schedule director's own detections in bench directories ({@code -bench});
 *  - bad: the run and all its continuations pass.
 * Each is described by the state at its first activation ({@link ActivationState}), and the report lists the features
 * most good prefixes share, rarest among bad prefixes first, with a greedy funnel over the bad ones; then the margins of
 * the decisions taken before the activation ({@link DecisionMargins}), most enriched first, with the go/no-go verdict of
 * plans/tracks/D-literature.md's step 0 ({@code MARGIN-VERDICT}).
 */
public class PrefixContrast
{
    public static void main(String[] args) throws IOException
    {
        List<String> configs = Contrast.HARD;
        int runs = 50000, branches = 5, maxBad = 20000;
        List<File> bench = new ArrayList<>();
        File out = new File("/home/agent/projects/bench/prefix");
        StringBuilder options = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-configs": configs = List.of(args[i + 1].split(",")); break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-branches": branches = Integer.parseInt(args[i + 1]); break;
                case "-max-bad": maxBad = Integer.parseInt(args[i + 1]); break;
                case "-bench": for (String d : args[i + 1].split(",")) bench.add(new File(d)); break;
                case "-out": out = new File(args[i + 1]); break;
                default: options.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        if (!Scenario.DESCRIBE_ACTIVATION)
            throw new IllegalStateException("Run with -Daccord.directed.activationState=true");
        out.mkdirs();
        for (String config : configs)
        {
            String own = FaultBench.config(config).options;
            ScenarioOptions scenarioOptions = ScenarioOptions.fromArgs(options + (own == null ? "" : " " + own) + " -director schedule -arrival-features true");
            try (PrintStream report = new PrintStream(new File(out, config + ".txt")))
            {
                analyse(config, scenarioOptions, runs, branches, maxBad, bench, report);
            }
            System.out.println("PREFIX " + config + " done");
        }
    }

    static void analyse(String config, ScenarioOptions options, int runs, int branches, int maxBad, List<File> bench, PrintStream report) throws IOException
    {
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        Contrast ids = new Contrast();
        ids.faults = cfg.faults;
        Contrast.Runs good = new Contrast.Runs("good prefixes"), bad = new Contrast.Runs("bad prefixes");
        int fresh = 0, continued = 0, own = 0, activated = 0;
        List<String> examples = new ArrayList<>();
        for (int i = 0 ; i < runs ; ++i)
        {
            Genome genome = Genome.random(0x5eed0000L + i, options);
            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            String outcome = FaultBench.outcome(genome, r);
            long at = firstActivation(cfg, r);
            if (at == Long.MAX_VALUE || r.activationState == null)
                continue;
            ++activated;
            if (Contrast.detected(outcome))
            {
                good.runs.add(ids(ids, r));
                ++fresh;
                if (examples.size() < 5) examples.add("fresh " + genome.lineage + " " + outcome);
                continue;
            }
            if (!outcome.equals("passed"))
                continue;
            boolean hit = false;
            for (int j = 0 ; j < branches && !hit ; ++j)
            {
                DirectedBurn.Result b = new DirectedBurn.Result();
                b.hashDecisions = false;
                b.redrawAt = at + 1;
                b.redrawSeed = 0x51177L * (i + 1) + 0x9E3779B97F4A7C15L * (j + 1);
                hit = Contrast.detected(FaultBench.outcome(genome, b));
            }
            if (hit)
            {
                good.runs.add(ids(ids, r));
                ++continued;
                if (examples.size() < 5) examples.add("continued " + genome.lineage);
            }
            else if (bad.runs.size() < maxBad)
            {
                bad.runs.add(ids(ids, r));
            }
        }

        // the schedule director's own detections, replayed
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
                Genome genome = Genome.parse(m.group(2), ScenarioOptions.fromArgs(m.group(1) + " -arrival-features true"));
                DirectedBurn.Result r = new DirectedBurn.Result();
                r.hashDecisions = false;
                String outcome = FaultBench.outcome(genome, r);
                if (Contrast.detected(outcome) && r.activationState != null)
                {
                    good.runs.add(ids(ids, r));
                    ++own;
                }
            }
        }

        report.printf("PREFIX %s: %d runs, activated %d; good prefixes %d (fresh detections %d, by continuation %d, own detections %d); bad %d%n",
                      config, runs, activated, good.runs.size(), fresh, continued, own, bad.runs.size());
        for (String e : examples) report.println("  e.g. " + e);
        if (good.runs.isEmpty()) return;
        report.printf("%n== state at first activation shared by >= 60%% of good prefixes: frequency among good | bad; rarest among bad first%n");
        List<Integer> shared = ids.shared(good, 0.6);
        shared.sort((a, b) -> {
            int c = Double.compare(bad.frequency(a), bad.frequency(b));
            return c != 0 ? c : Double.compare(good.frequency(b), good.frequency(a));
        });
        int shown = 0;
        for (int f : shared)
        {
            if (shown++ >= 60) break;
            report.printf("  %5.2f | %7.4f  %s%n", good.frequency(f), bad.frequency(f), ids.names.get(f));
        }
        report.printf("  funnel (bad prefixes having the features shared by >= 80%% of good ones, rarest first):%n");
        ids.funnel(ids.shared(good, 0.8), bad, good, report);
        margins(config, ids, good, bad, report);
    }

    /**
     * the go/no-go thresholds of plans/tracks/D-literature.md, step 0 (stated before the full run): a conditional lift of
     * 4 is what a 1.5x gain needs (the adoption rule's threshold) if descent sets the margin in about half its siblings,
     * each costing about 1.3x a fresh run (1.5 x 1.3 / 0.5 ~ 4)
     */
    static final double GO_GOOD = 0.5, GO_RATIO = 4, WEAK_GOOD = 0.3, WEAK_RATIO = 2.5;
    static final int GO_MIN_GOOD = 10;

    /**
     * whether a feature is a low value of a knowledge margin or witness count ({@link DecisionMargins}): the kind of
     * condition support-margin descent can set by deferring one delivery (plans/tracks/D-literature.md, section 6)
     */
    static boolean isLowKnowledgeMargin(String name)
    {
        if (!isMargin(name)) return false;
        if (name.endsWith(" any<=0") || name.endsWith(" any<=1")) return true;
        Matcher m = Pattern.compile(" (saw|acc|com|sawx|ownfast|ownfastx|ownacc|reached|reachx)(\\([^)]*\\))?=(<0|0|1)$").matcher(name);
        return m.find();
    }

    static boolean isMargin(String name)
    {
        return name.startsWith("at:m:") || name.startsWith("at:M:") || name.startsWith("at:o:");
    }

    /**
     * The margins of the decisions taken before the first activation ({@link DecisionMargins}): those most enriched
     * among good prefixes, and the step-0 verdict for this configuration (plans/tracks/D-literature.md, step 0). With g
     * and b a feature's frequencies among good and bad prefixes, g/b is the lift in P(good) that making it hold would
     * give the routes that have it (good prefixes being rare), and g the share of routes that have it. But descent can
     * only lower the margins of decisions (or rounds) that occur, not make them occur; so the verdict uses the
     * <em>conditional</em> lift c = (g/g_d) / (b/b_d), with g_d and b_d the frequencies of the decision itself (its
     * {@code decided} or {@code open} feature), for the per-decision ({@code m:}) and per-round ({@code o:}) features:
     * GO if some low knowledge margin has g at least {@link #GO_GOOD} and c at least {@link #GO_RATIO}, with at least
     * {@link #GO_MIN_GOOD} good prefixes; WEAK if some has g at least {@link #WEAK_GOOD} and c at least
     * {@link #WEAK_RATIO}; else NO. Summaries ({@code M:}) are listed but not used.
     */
    static void margins(String config, Contrast ids, Contrast.Runs good, Contrast.Runs bad, PrintStream report)
    {
        List<Integer> features = new ArrayList<>();
        for (int f = 0 ; f < ids.names.size() ; ++f)
        {
            String name = ids.names.get(f);
            if (isMargin(name) && good.frequency(f) >= 0.3) features.add(f);
        }
        features.sort((a, b) -> Double.compare(ratio(good, bad, b), ratio(good, bad, a)));
        report.printf("%n== decision margins before the first activation, shared by >= 30%% of good prefixes: good | bad | lift g/b | conditional lift c; most enriched first (* = low knowledge margin)%n");
        int shown = 0;
        List<String> go = new ArrayList<>(), weak = new ArrayList<>();
        for (int f : features)
        {
            String name = ids.names.get(f);
            double g = good.frequency(f), b = bad.frequency(f), r = ratio(good, bad, f);
            Integer base = ids.ids.get(baseOf(name));
            double c = base == null ? Double.NaN : r / ratio(good, bad, base);
            boolean low = isLowKnowledgeMargin(name);
            if (shown++ < 80)
                report.printf("  %5.2f | %7.4f | %6.2f | %5.2f %s %s%n", g, b, r, c, low ? "*" : " ", name);
            if (!low || base == null || good.runs.size() < GO_MIN_GOOD) continue;
            if (g >= GO_GOOD && c >= GO_RATIO) go.add(String.format("%s (g %.2f, b %.4f, c %.2f)", name, g, b, c));
            else if (g >= WEAK_GOOD && c >= WEAK_RATIO) weak.add(String.format("%s (g %.2f, b %.4f, c %.2f)", name, g, b, c));
        }
        String verdict = good.runs.size() < GO_MIN_GOOD ? "TOO-FEW-GOOD" : !go.isEmpty() ? "GO" : !weak.isEmpty() ? "WEAK" : "NO";
        String line = String.format("MARGIN-VERDICT %s %s good=%d bad=%d go=%d weak=%d%s", config, verdict, good.runs.size(), bad.runs.size(), go.size(), weak.size(),
                                    go.isEmpty() ? (weak.isEmpty() ? "" : " e.g. " + weak.get(0)) : " e.g. " + go.get(0));
        report.println(line);
        for (String g : go) report.println("  go: " + g);
        for (String w : weak.subList(0, Math.min(10, weak.size()))) report.println("  weak: " + w);
        System.out.println(line);
    }

    /** the presence feature of a per-decision or per-round margin feature's decision or round, if any */
    static @javax.annotation.Nullable String baseOf(String name)
    {
        int space = name.lastIndexOf(' ');
        if (space < 0) return null;
        if (name.startsWith("at:m:")) return name.substring(0, space) + " decided";
        if (name.startsWith("at:o:")) return name.substring(0, space) + " open";
        return null;
    }

    private static double ratio(Contrast.Runs good, Contrast.Runs bad, int f)
    {
        double b = bad.frequency(f);
        return good.frequency(f) / Math.max(b, 1.0 / Math.max(1, bad.runs.size()));
    }

    static long firstActivation(FaultBench.Config cfg, DirectedBurn.Result r)
    {
        long at = Long.MAX_VALUE;
        for (Fault fault : cfg.faults)
            at = Math.min(at, r.activatedAt.getOrDefault(fault.name(), Long.MAX_VALUE));
        return at;
    }

    /**
     * the run's features: the state at its first activation ({@code at:}), and as {@link Contrast} describes it, what
     * it had ({@code has:}) and what it observed before the activation ({@code pre:}), relabelled by TxnId order
     */
    static Set<Integer> ids(Contrast ids, DirectedBurn.Result r)
    {
        Set<Integer> result = new HashSet<>();
        for (String f : r.activationState) result.add(ids.id("at:" + f));
        for (int f : ids.features(r))
        {
            String name = ids.names.get(f);
            if ((name.startsWith("has:") || name.startsWith("pre:")) && (name.contains("TE") || name.contains("TL") || !name.matches(".*\\bT[01]\\b.*")))
                result.add(f);
        }
        return result;
    }
}
