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

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs {@link FaultBench} trials in parallel, in several worker JVMs (as {@link accord.api.ProtocolModifiers.Faults}
 * are global, a JVM runs one trial at a time), and estimates for each configuration and search mode how quickly its
 * fault is detected, with confidence intervals, so that strategies may be compared with enough trials to tell them
 * apart.
 *
 * Every trial is appended to {@code <out>/trials.tsv} as it completes ({@link Record}). An interrupted run resumes
 * where it left off when rerun with the same arguments, and more trials may be added later with {@code -first-trial}.
 * A trial has the same outcome as the same trial of {@link FaultBench} with the same {@code -loop-seed} and options.
 *
 * Statistics ({@link Estimate}): we model detection as a Poisson process in CPU time, so that a trial that does not
 * detect within its budget still contributes its CPU time (a censored observation). The rate of detection is then
 * estimated by detections per CPU-second over all trials, with an exact (Garwood) 95% interval. Each group of
 * configurations ({@link FaultBench.Group}) is scored by the mean over its configurations of the estimated probability
 * of detection within a horizon, i.e. the fraction of its faults we expect to detect with that budget per fault.
 * Comparing with a baseline ({@code -compare}) tests each pair of rates for equality, conditioning on their total
 * detections.
 *
 * Usage:
 *   ParallelBench [-out DIR] [-jobs N] [-xmx SIZE] [-configs SELECTOR] [-modes a,b] [-trials N] [-first-trial N]
 *                 [-loop-seed S] [-budget-seconds S] [-horizon S] [-defaults B] [-workload main|keys2] [other FaultBench options and scenario options]
 *   ParallelBench -summarise a.tsv[,b.tsv...] [-compare baseline.tsv[,...]] [-horizon S] [-heldout-details B]
 *
 * Held-out groups ({@link #HELD_OUT}: UNSEEN, HELDOUT2) are reported as group scores only, in the summary, the
 * comparison and the progress lines, so that no agent sees their per-configuration results by accident; their
 * per-configuration lines (and reproducers) are printed only with {@code -heldout-details true}. trials.tsv keeps
 * everything.
 *
 * Scenario options given are appended to {@link #DEFAULT_OPTIONS} (so override them), unless {@code -defaults false};
 * {@code -workload keys2} uses {@link ScenarioOptions#BENCH_KEYS2_OPTIONS} instead (the keys-2 bench set, by default on
 * {@code @keys2}: {@link FaultBench#KEYS2_SET}; Track A R67).
 * The configuration selector is as for {@link FaultBench#select}, by default
 * {@code @control,@tuned,@unseen,-privileged-multi-key,-replica-execution,-replica-execution-fixed,-track-stable-fixed}:
 * the first needs intra-node interleaving, which we do not simulate yet, replica execution stalls in directed runs
 * whether or not its fault is enabled (see plans/archive/PLAN-checkpoints-1-17.md), and track-stable-fixed is only for attribution. Each configuration's own options ({@link FaultBench.Config#options}) are
 * appended last. Workers log with {@code directed-bench-logback.xml} (quiet) unless {@code -Dlogback.configurationFile}
 * is given to this JVM, and their output is in {@code <out>/worker-N.log}.
 */
public class ParallelBench
{
    static final String DEFAULT_OPTIONS = ScenarioOptions.BENCH_OPTIONS;
    static final String TRIALS_FILE = "trials.tsv";

    /**
     * A trial to run: a configuration and mode, the trial's index and loop seed (which determine its seeds, see
     * {@link FaultBench#trialSeed}), and the remaining {@link FaultBench} options (including scenario options)
     */
    static final class Unit
    {
        final String config, mode;
        final int trial;
        final long loopSeed;
        final String args;

        Unit(String config, String mode, int trial, long loopSeed, String args)
        {
            this.config = config;
            this.mode = mode;
            this.trial = trial;
            this.loopSeed = loopSeed;
            this.args = args.trim();
        }

        String toLine()
        {
            return String.join("\t", config, mode, Integer.toString(trial), Long.toString(loopSeed), args);
        }

        static Unit parse(String line)
        {
            String[] f = line.split("\t", -1);
            return new Unit(f[0], f[1], Integer.parseInt(f[2]), Long.parseLong(f[3]), f.length > 4 ? f[4] : "");
        }

        String key()
        {
            return toLine();
        }

        @Override
        public String toString()
        {
            return config + ' ' + mode + " trial " + trial;
        }
    }

    /**
     * The result of a trial, as a line of {@link #TRIALS_FILE}
     */
    static final class Record
    {
        static final String NOT_DETECTED = "-";
        static final String HEADER = "#config\tmode\ttrial\tloopSeed\targs\tgroup\tbudget\toutcome\tcpuSeconds\truns\toverBudget\tactivations\tbranches\tfeatures\treproduce\tsummary\tlimits\tlimitExamples";

        final Unit unit;
        final String group;
        final double budget;
        /** the kind of failure detected (see {@link FaultBench#classify}), or {@link #NOT_DETECTED} */
        final String outcome;
        /** CPU time to the detection, or of the whole trial */
        final double cpuSeconds;
        final long runs;
        final int overBudget;
        /** fault activations, e.g. {@code TXN_INSTABILITY=12,...} */
        final String activations;
        /** branch events, e.g. {@code PREACCEPT_VOTE_FAST=1234,...} */
        final String branches;
        final String features, reproduce, summary;
        /** inconclusive runs by kind (see {@link FaultBench#limitKind}), e.g. {@code incomplete=2,cpu=1}, and an example of each */
        final String limits, limitExamples;

        Record(Unit unit, String group, double budget, String outcome, double cpuSeconds, long runs, int overBudget,
               String activations, String branches, String features, String reproduce, String summary, String limits, String limitExamples)
        {
            this.limits = clean(limits);
            this.limitExamples = clean(limitExamples);
            this.unit = unit;
            this.group = group;
            this.budget = budget;
            this.outcome = outcome;
            this.cpuSeconds = cpuSeconds;
            this.runs = runs;
            this.overBudget = overBudget;
            this.activations = clean(activations);
            this.branches = clean(branches);
            this.features = clean(features);
            this.reproduce = clean(reproduce);
            this.summary = clean(summary);
        }

        private static String clean(String s)
        {
            return s.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
        }

        boolean detected()
        {
            return !outcome.equals(NOT_DETECTED);
        }

        String toLine()
        {
            return String.join("\t", unit.toLine(), group, Double.toString(budget), outcome, String.format("%.3f", cpuSeconds),
                               Long.toString(runs), Integer.toString(overBudget), activations, branches, features, reproduce, summary,
                               limits, limitExamples);
        }

        static Record parse(String line)
        {
            String[] f = line.split("\t", -1);
            Unit unit = new Unit(f[0], f[1], Integer.parseInt(f[2]), Long.parseLong(f[3]), f[4]);
            return new Record(unit, f[5], Double.parseDouble(f[6]), f[7], Double.parseDouble(f[8]), Long.parseLong(f[9]),
                              Integer.parseInt(f[10]), f[11], f[12], f[13], f[14], f[15],
                              // (records written before limits were recorded have no such columns)
                              f.length > 16 ? f[16] : "", f.length > 17 ? f[17] : "");
        }

        static String encode(Map<String, ? extends Number> counts)
        {
            StringBuilder sb = new StringBuilder();
            counts.forEach((k, v) -> sb.append(sb.length() == 0 ? "" : ",").append(k).append('=').append(v));
            return sb.toString();
        }

        static Map<String, Long> counts(String encoded)
        {
            Map<String, Long> counts = new TreeMap<>();
            if (encoded.isEmpty()) return counts;
            for (String item : encoded.split(","))
            {
                int eq = item.lastIndexOf('=');
                counts.merge(item.substring(0, eq), Long.parseLong(item.substring(eq + 1)), Long::sum);
            }
            return counts;
        }
    }

    static List<Record> read(Path file) throws IOException
    {
        List<Record> records = new ArrayList<>();
        if (!Files.exists(file)) return records;
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8))
        {
            if (line.isBlank() || line.startsWith("#")) continue;
            records.add(Record.parse(line));
        }
        return records;
    }

    static List<Record> readAll(String files) throws IOException
    {
        List<Record> records = new ArrayList<>();
        for (String file : files.split(","))
        {
            Path path = Path.of(file);
            if (Files.isDirectory(path)) path = path.resolve(TRIALS_FILE);
            records.addAll(read(path));
        }
        return records;
    }

    /**
     * The estimated rate of detection of a configuration in one mode (and with the same options), from its trials
     */
    static final class Estimate
    {
        final String config, mode, args, group;
        int trials, detections, overBudget;
        double cpuSeconds, maxBudget;
        long runs;
        final List<Double> detectionTimes = new ArrayList<>();
        final Map<String, Long> activations = new TreeMap<>();
        final Map<String, Long> limits = new TreeMap<>();
        final Set<String> kinds = new HashSet<>();
        String firstReproducer;

        Estimate(String config, String mode, String args, String group)
        {
            this.config = config;
            this.mode = mode;
            this.args = args;
            this.group = group;
        }

        void add(Record record)
        {
            ++trials;
            cpuSeconds += record.cpuSeconds;
            runs += record.runs;
            overBudget += record.overBudget;
            maxBudget = Math.max(maxBudget, record.budget);
            Record.counts(record.activations).forEach((k, v) -> activations.merge(k, v, Long::sum));
            Record.counts(record.limits).forEach((k, v) -> limits.merge(k, v, Long::sum));
            if (record.detected())
            {
                ++detections;
                detectionTimes.add(record.cpuSeconds);
                kinds.add(record.outcome);
                if (firstReproducer == null) firstReproducer = record.reproduce;
            }
        }

        /** detections per CPU-second */
        double rate()
        {
            return detections / cpuSeconds;
        }

        /** the 95% interval of the rate */
        double rateLower()
        {
            return detections == 0 ? 0 : Stats.chiSquaredQuantile(0.025, 2 * detections) / (2 * cpuSeconds);
        }

        double rateUpper()
        {
            return Stats.chiSquaredQuantile(0.975, 2 * detections + 2) / (2 * cpuSeconds);
        }

        /** the estimated probability of detection within the given CPU time */
        double pDetect(double horizon)
        {
            return 1 - Math.exp(-rate() * horizon);
        }

        double medianDetection()
        {
            List<Double> sorted = new ArrayList<>(detectionTimes);
            sorted.sort(Double::compare);
            return sorted.get(sorted.size() / 2);
        }

        String describe(double horizon)
        {
            String mttd = detections == 0 ? String.format(">%ss (95%% >%ss)", seconds(cpuSeconds), seconds(1 / rateUpper()))
                                          : String.format("%ss [%s, %s]", seconds(cpuSeconds / detections), seconds(1 / rateUpper()), seconds(1 / rateLower()));
            return String.format("%-28s %-8s %3d/%-3d  MTTD %-24s P@%.0fs %4.2f  median %s  runs/s %5.0f%s  %s",
                                 config, mode, detections, trials, mttd, horizon, pDetect(horizon),
                                 detections == 0 ? "-" : String.format("%.1fs", medianDetection()),
                                 runs / cpuSeconds,
                                 overBudget == 0 ? "" : "  inconclusive " + (limits.isEmpty() ? Integer.toString(overBudget) : Record.encode(limits)),
                                 describeActivations());
        }

        private static String seconds(double seconds)
        {
            return String.format(seconds < 10 ? "%.1f" : "%.0f", seconds);
        }

        private String describeActivations()
        {
            if (activations.isEmpty()) return "";
            StringBuilder sb = new StringBuilder("act/s");
            activations.forEach((k, v) -> sb.append(' ').append(k).append('=').append(String.format("%.1f", v / cpuSeconds)));
            return sb.toString();
        }
    }

    /**
     * @return the options of the record's trial, less those its configuration adds ({@link FaultBench.Config#options}),
     *         so that trials of different configurations with the same options given to us are grouped together
     */
    /** the groups whose per-configuration results are withheld unless {@link #heldoutDetails} */
    static final Set<String> HELD_OUT = Set.of(FaultBench.Group.UNSEEN.name(), FaultBench.Group.HELDOUT2.name(), "HELDOUT2-HARD");
    /** whether to print held-out groups' per-configuration lines ({@code -heldout-details true}) */
    static boolean heldoutDetails = false;

    static boolean withheld(String group)
    {
        return !heldoutDetails && HELD_OUT.contains(group);
    }

    static final String WITHHELD = "  (per-configuration lines withheld: a held-out group; -heldout-details true prints them)";

    static String sharedArgs(Record record)
    {
        String args = record.unit.args;
        FaultBench.Config config = FaultBench.CONFIGS.get(record.unit.config);
        if (config != null && !config.options.isEmpty() && args.endsWith(' ' + config.options))
            args = args.substring(0, args.length() - config.options.length() - 1);
        return args;
    }

    static Map<String, Estimate> estimate(List<Record> records, boolean byArgs)
    {
        Map<String, Estimate> estimates = new LinkedHashMap<>();
        for (Record record : records)
        {
            String args = byArgs ? sharedArgs(record) : "";
            String key = record.unit.config + '\t' + record.unit.mode + '\t' + args;
            estimates.computeIfAbsent(key, k -> new Estimate(record.unit.config, record.unit.mode, args, record.group)).add(record);
        }
        return estimates;
    }

    static List<String> summarise(List<Record> records, double horizon)
    {
        List<String> out = new ArrayList<>();
        if (records.isEmpty()) { out.add("No trials"); return out; }
        Set<String> argSets = new HashSet<>();
        for (Record r : records) argSets.add(sharedArgs(r));
        boolean byArgs = argSets.size() > 1;
        if (horizon <= 0)
            for (Record r : records) horizon = Math.max(horizon, r.budget);

        Map<String, Estimate> estimates = estimate(records, byArgs);
        if (!byArgs) out.add("Options: " + argSets.iterator().next());
        out.add(String.format("MTTD: mean CPU-seconds to detect [95%% interval]; P@%.0fs: estimated probability of detection within %.0f CPU-seconds", horizon, horizon));
        // by group, then configuration, then mode
        Map<String, List<Estimate>> byGroup = new TreeMap<>();
        List<String> order = new ArrayList<>(FaultBench.CONFIGS.keySet());
        List<Estimate> sorted = new ArrayList<>(estimates.values());
        sorted.sort(Comparator.<Estimate>comparingInt(e -> order.indexOf(e.config)).thenComparing(e -> e.mode).thenComparing(e -> e.args));
        for (Estimate e : sorted)
            byGroup.computeIfAbsent(e.group, k -> new ArrayList<>()).add(e);
        for (Map.Entry<String, List<Estimate>> group : byGroup.entrySet())
        {
            out.add("");
            out.add("== " + group.getKey());
            if (withheld(group.getKey())) out.add(WITHHELD);
            else for (Estimate e : group.getValue())
                out.add("  " + e.describe(horizon) + (byArgs ? "  [" + e.args + ']' : ""));

            addScoreLines(out, "score", group.getValue(), horizon, byArgs);
            if (group.getKey().equals(FaultBench.Group.HELDOUT2.name()))
            {
                List<Estimate> hard = new ArrayList<>();
                for (Estimate e : group.getValue())
                    if (FaultBench.HELDOUT2_HARD.contains(e.config)) hard.add(e);
                if (!hard.isEmpty())
                    addScoreLines(out, "score HELDOUT2-HARD", hard, horizon, byArgs);
            }
        }

        List<String> falsePositives = new ArrayList<>();
        for (Record r : records)
            if (r.detected() && r.group.equals(FaultBench.Group.CONTROL.name()))
                falsePositives.add(r.unit + ": " + r.outcome + "; " + r.reproduce + "; " + r.summary);
        if (!falsePositives.isEmpty())
        {
            out.add("");
            out.add("!! FAILURES IN CONTROL CONFIGURATIONS (false positives or new bugs):");
            for (String fp : falsePositives) out.add("  " + fp);
        }

        List<String> unattributed = new ArrayList<>();
        Map<String, Integer> unattributedWithheld = new TreeMap<>();
        for (Record r : records)
        {
            if (!r.detected() || !r.summary.startsWith(FaultBench.UNATTRIBUTED)) continue;
            if (withheld(r.group)) unattributedWithheld.merge(r.group, 1, Integer::sum);
            else unattributed.add(r.unit + ": " + r.outcome + "; " + r.reproduce + "; " + r.summary);
        }
        unattributedWithheld.forEach((g, n) -> unattributed.add(g + ": " + n + " (withheld: a held-out group; -heldout-details true prints them)"));
        if (!unattributed.isEmpty())
        {
            out.add("");
            out.add("!! DETECTIONS NOT ATTRIBUTABLE TO THEIR FAULTS (counted above; oracle false positives or bugs present without the fault):");
            for (String u : unattributed) out.add("  " + u);
        }

        // liveness: inconclusive runs in control configurations are harness stalls or liveness bugs (see plans/archive/PLAN-checkpoints-1-17.md)
        Map<String, Long> controlLimits = new TreeMap<>();
        List<String> examples = new ArrayList<>();
        for (Record r : records)
        {
            if (!r.group.equals(FaultBench.Group.CONTROL.name()) || r.limits.isEmpty()) continue;
            Record.counts(r.limits).forEach((k, v) -> controlLimits.merge(k, v, Long::sum));
            if (examples.size() < 10) examples.add(r.unit.config + ": " + r.limitExamples);
        }
        if (!controlLimits.isEmpty())
        {
            out.add("");
            out.add("Inconclusive runs in control configurations: " + Record.encode(controlLimits));
            for (String example : examples) out.add("  " + example);
        }
        return out;
    }

    private static void addScoreLines(List<String> out, String prefix, List<Estimate> estimates, double horizon, boolean byArgs)
    {
        Map<String, double[]> score = new TreeMap<>();
        for (Estimate e : estimates)
        {
            double[] s = score.computeIfAbsent(e.mode + (byArgs ? " [" + e.args + ']' : ""), k -> new double[8]);
            s[0] += e.pDetect(horizon);
            s[1] += e.detections > 0 ? 1 : 0;
            s[2] += 1;
            s[3] += e.detections;
            s[4] += e.trials;
            s[5] += e.pDetect(15);
            s[6] += e.pDetect(60);
            s[7] += e.pDetect(120);
        }
        for (Map.Entry<String, double[]> e : score.entrySet())
        {
            double[] s = e.getValue();
            out.add(String.format("  %s %-8s detected %.0f/%.0f (trials %.0f/%.0f), mean P@%.0fs %.2f (P@15s/60s/120s %.2f/%.2f/%.2f)",
                                  prefix, e.getKey(), s[1], s[2], s[3], s[4], horizon, s[0] / s[2], s[5] / s[2], s[6] / s[2], s[7] / s[2]));
        }
    }

    private static final class GroupComparison
    {
        int configs, baseDetections, baseTrials, candDetections, candTrials;
        double baseP, candP, baseP15, candP15, baseP60, candP60, baseP120, candP120;
        final List<int[]> counts = new ArrayList<>();
        final List<double[]> times = new ArrayList<>();

        void add(Estimate b, Estimate c, double horizon)
        {
            ++configs;
            baseDetections += b.detections;
            baseTrials += b.trials;
            candDetections += c.detections;
            candTrials += c.trials;
            baseP += b.pDetect(horizon);
            candP += c.pDetect(horizon);
            baseP15 += b.pDetect(15);
            candP15 += c.pDetect(15);
            baseP60 += b.pDetect(60);
            candP60 += c.pDetect(60);
            baseP120 += b.pDetect(120);
            candP120 += c.pDetect(120);
            counts.add(new int[] { b.detections, c.detections });
            times.add(new double[] { b.cpuSeconds, c.cpuSeconds });
        }

        String describe(String key, double horizon)
        {
            String ratio = Stats.stratifiedRateRatio(counts, times);
            double p = Stats.stratifiedEqualRatesP(counts, times);
            return String.format("  score %-22s trials %3d/%-3d -> %3d/%-3d  ratio %5s  p %.3f%s  mean P@%.0fs %.2f -> %.2f (P@15s/60s/120s %.2f/%.2f/%.2f -> %.2f/%.2f/%.2f, over %d configs)",
                                 key, baseDetections, baseTrials, candDetections, candTrials,
                                 ratio, p, p < 0.05 ? " *" : "  ",
                                 horizon, baseP / configs, candP / configs,
                                 baseP15 / configs, baseP60 / configs, baseP120 / configs,
                                 candP15 / configs, candP60 / configs, candP120 / configs, configs);
        }
    }

    static List<String> compare(List<Record> baseline, List<Record> candidate, double horizon)
    {
        List<String> out = new ArrayList<>();
        if (horizon <= 0)
            for (Record r : candidate) horizon = Math.max(horizon, r.budget);
        Map<String, Estimate> base = estimate(baseline, false), cand = estimate(candidate, false);
        out.add(String.format("Comparison with baseline: rates (detections per CPU-hour), their ratio, and p (exact conditional test of equal rates); P@%.0fs", horizon));
        Map<String, GroupComparison> scores = new TreeMap<>();
        boolean anyWithheld = false;
        for (Map.Entry<String, Estimate> e : cand.entrySet())
        {
            Estimate c = e.getValue(), b = base.get(e.getKey());
            if (b == null) continue;
            double p = Stats.equalRatesP(b.detections, b.cpuSeconds, c.detections, c.cpuSeconds);
            String ratio = b.detections == 0 ? (c.detections == 0 ? "-" : "inf") : String.format("%.2f", c.rate() / b.rate());
            anyWithheld |= withheld(c.group);
            if (!withheld(c.group)) out.add(String.format("  %-12s %-28s %-8s base %3d/%-3d %7.1f/h  cand %3d/%-3d %7.1f/h  ratio %5s  p %.3f%s  P %.2f -> %.2f",
                                  c.group, c.config, c.mode, b.detections, b.trials, 3600 * b.rate(), c.detections, c.trials, 3600 * c.rate(),
                                  ratio, p, p < 0.05 ? " *" : "  ", b.pDetect(horizon), c.pDetect(horizon)));
            scores.computeIfAbsent(c.group + ' ' + c.mode, k -> new GroupComparison()).add(b, c, horizon);
            if (c.group.equals(FaultBench.Group.HELDOUT2.name()) && FaultBench.HELDOUT2_HARD.contains(c.config))
                scores.computeIfAbsent("HELDOUT2-HARD " + c.mode, k -> new GroupComparison()).add(b, c, horizon);
        }
        double h = horizon;
        if (anyWithheld)
            out.add(WITHHELD);
        scores.forEach((k, s) -> out.add(s.describe(k, h)));
        return out;
    }

    /**
     * Statistical functions for {@link Estimate} (we have no statistics library on the test classpath)
     */
    static final class Stats
    {
        private Stats() {}

        static double logGamma(double x)
        {
            // Lanczos approximation
            double[] c = { 76.18009172947146, -86.50532032941677, 24.01409824083091, -1.231739572450155, 0.1208650973866179e-2, -0.5395239384953e-5 };
            double y = x, tmp = x + 5.5;
            tmp -= (x + 0.5) * Math.log(tmp);
            double ser = 1.000000000190015;
            for (double v : c) ser += v / ++y;
            return -tmp + Math.log(2.5066282746310005 * ser / x);
        }

        /** the regularised lower incomplete gamma function P(a, x) */
        static double gammaP(double a, double x)
        {
            if (x <= 0) return 0;
            if (x < a + 1)
            {
                double ap = a, sum = 1 / a, del = sum;
                for (int n = 0 ; n < 1000 ; ++n)
                {
                    del *= x / ++ap;
                    sum += del;
                    if (Math.abs(del) < Math.abs(sum) * 1e-15) break;
                }
                return sum * Math.exp(-x + a * Math.log(x) - logGamma(a));
            }
            // continued fraction for Q(a, x) (modified Lentz)
            double b = x + 1 - a, c = 1 / 1e-300, d = 1 / b, h = d;
            for (int i = 1 ; i < 1000 ; ++i)
            {
                double an = -i * (i - a);
                b += 2;
                d = an * d + b; if (Math.abs(d) < 1e-300) d = 1e-300;
                c = b + an / c; if (Math.abs(c) < 1e-300) c = 1e-300;
                d = 1 / d;
                double del = d * c;
                h *= del;
                if (Math.abs(del - 1) < 1e-15) break;
            }
            return 1 - Math.exp(-x + a * Math.log(x) - logGamma(a)) * h;
        }

        static double chiSquaredQuantile(double p, int degrees)
        {
            double lo = 0, hi = Math.max(10, degrees * 10.0);
            while (gammaP(degrees / 2.0, hi / 2) < p) hi *= 2;
            for (int i = 0 ; i < 200 ; ++i)
            {
                double mid = (lo + hi) / 2;
                if (gammaP(degrees / 2.0, mid / 2) < p) lo = mid;
                else hi = mid;
            }
            return (lo + hi) / 2;
        }

        static double logChoose(int n, int k)
        {
            return logGamma(n + 1) - logGamma(k + 1) - logGamma(n - k + 1);
        }

        /**
         * Two sided exact test that two Poisson processes observed for t1 and t2 with d1 and d2 events have equal
         * rates: conditional on d1 + d2, d1 is binomial with p = t1 / (t1 + t2) if they do
         */
        static double equalRatesP(int d1, double t1, int d2, double t2)
        {
            int n = d1 + d2;
            if (n == 0) return 1;
            double p = t1 / (t1 + t2);
            double[] probabilities = new double[n + 1];
            for (int k = 0 ; k <= n ; ++k)
                probabilities[k] = Math.exp(logChoose(n, k) + k * Math.log(p) + (n - k) * Math.log1p(-p));
            double observed = probabilities[d1], sum = 0;
            for (double q : probabilities)
                if (q <= observed * (1 + 1e-9)) sum += q;
            return Math.min(1, sum);
        }

        /**
         * Mantel-Haenszel stratified rate ratio (candidate / baseline) across configurations in a group
         */
        static String stratifiedRateRatio(List<int[]> counts, List<double[]> times)
        {
            double num = 0, den = 0;
            for (int i = 0 ; i < counts.size() ; ++i)
            {
                int d1 = counts.get(i)[0], d2 = counts.get(i)[1];
                double t1 = times.get(i)[0], t2 = times.get(i)[1];
                if (t1 + t2 <= 0) continue;
                num += d2 * t1 / (t1 + t2);
                den += d1 * t2 / (t1 + t2);
            }
            return den == 0 ? (num == 0 ? "-" : "inf") : String.format("%.2f", num / den);
        }

        /**
         * Two-sided exact stratified conditional test of equal rates across configurations: conditional on
         * n_i = d_{1,i} + d_{2,i} in each stratum, sum_i d_{1,i} has the Poisson-binomial distribution of
         * independent Binomial(n_i, t_{1,i} / (t_{1,i} + t_{2,i})) variables
         */
        static double stratifiedEqualRatesP(List<int[]> counts, List<double[]> times)
        {
            double[] dist = { 1.0 };
            int observedD1 = 0;
            for (int i = 0 ; i < counts.size() ; ++i)
            {
                int d1 = counts.get(i)[0], d2 = counts.get(i)[1], n = d1 + d2;
                double t1 = times.get(i)[0], t2 = times.get(i)[1];
                if (n == 0 || t1 + t2 <= 0) continue;
                observedD1 += d1;
                double p = t1 / (t1 + t2);
                double[] binom = new double[n + 1];
                for (int k = 0 ; k <= n ; ++k)
                    binom[k] = p <= 0 ? (k == 0 ? 1 : 0) : p >= 1 ? (k == n ? 1 : 0)
                                                                  : Math.exp(logChoose(n, k) + k * Math.log(p) + (n - k) * Math.log1p(-p));
                double[] next = new double[dist.length + n];
                for (int a = 0 ; a < dist.length ; ++a)
                {
                    if (dist[a] == 0) continue;
                    for (int b = 0 ; b <= n ; ++b)
                        next[a + b] += dist[a] * binom[b];
                }
                dist = next;
            }
            if (dist.length <= 1) return 1;
            double observed = dist[observedD1], sum = 0;
            for (double q : dist)
                if (q <= observed * (1 + 1e-9)) sum += q;
            return Math.min(1, sum);
        }
    }

    /**
     * A worker JVM running {@link FaultBench#worker}, and the thread feeding it units
     */
    private static final class Worker extends Thread
    {
        final int id;
        final List<String> command;
        final File log;
        final ConcurrentLinkedQueue<Unit> queue;
        final Results results;

        Worker(int id, List<String> command, File log, ConcurrentLinkedQueue<Unit> queue, Results results)
        {
            super("worker-" + id);
            this.id = id;
            this.command = command;
            this.log = log;
            this.queue = queue;
            this.results = results;
        }

        @Override
        public void run()
        {
            Unit unit = null;
            try (PrintWriter logOut = new PrintWriter(Files.newBufferedWriter(log.toPath(), StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND), true))
            {
                while (!queue.isEmpty())
                {
                    Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
                    try (Writer in = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
                         BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8)))
                    {
                        while ((unit = queue.poll()) != null)
                        {
                            logOut.println("UNIT " + unit.toLine());
                            in.write(unit.toLine() + '\n');
                            in.flush();
                            String line;
                            Record record = null;
                            while ((line = out.readLine()) != null)
                            {
                                if (line.startsWith("RESULT\t")) { record = Record.parse(line.substring("RESULT\t".length())); break; }
                                logOut.println(line);
                            }
                            if (record == null)
                            {
                                // the worker died: report, and start another for the remaining units
                                results.failed(unit, log);
                                break;
                            }
                            results.add(record);
                            unit = null;
                        }
                    }
                    finally
                    {
                        process.destroy();
                        process.waitFor();
                    }
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static final class Results
    {
        final Path file;
        final int total;
        final AtomicInteger done = new AtomicInteger();
        final long startNanos = System.nanoTime();

        Results(Path file, int total)
        {
            this.file = file;
            this.total = total;
        }

        synchronized void add(Record record) throws IOException
        {
            boolean exists = Files.exists(file);
            try (Writer out = Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND))
            {
                if (!exists) out.write(Record.HEADER + '\n');
                out.write(record.toLine() + '\n');
            }
            int n = done.incrementAndGet();
            if (withheld(record.group))
            {
                System.out.printf("[%d/%d %.0fm] %-28s %-8s trial %-3d %s%n", n, total, (System.nanoTime() - startNanos) / 60e9,
                                  "(" + record.group + ")", record.unit.mode, record.unit.trial, record.detected() ? "detected" : "not detected");
                return;
            }
            System.out.printf("[%d/%d %.0fm] %-28s %-8s trial %-3d %s%n", n, total, (System.nanoTime() - startNanos) / 60e9,
                              record.unit.config, record.unit.mode, record.unit.trial,
                              record.detected() ? String.format("%s after %.1fs cpu (%d runs): %s", record.outcome, record.cpuSeconds, record.runs, record.reproduce)
                                                : String.format("not detected in %.0fs cpu (%d runs)", record.cpuSeconds, record.runs));
        }

        synchronized void failed(Unit unit, File log)
        {
            done.incrementAndGet();
            System.out.printf("!! worker died running %s; see %s%n", unit, log);
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException
    {
        String out = "build/parallel-bench", selector = "@control,@tuned,@unseen,-privileged-multi-key,-replica-execution,-replica-execution-fixed,-track-stable-fixed", xmx = "1g", summarise = null, compare = null;
        List<String> modes = List.of("directed", "guided");
        int jobs = Math.max(1, Runtime.getRuntime().availableProcessors() - 1), trials = 5, firstTrial = 0;
        long loopSeed = 51;
        double budget = 120, horizon = 0;
        boolean defaults = true;
        String workload = "main";
        boolean selectorGiven = false;
        List<String> scenario = new ArrayList<>(), settings = new ArrayList<>();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            String value = args[i + 1];
            switch (args[i])
            {
                case "-out": out = value; break;
                case "-jobs": jobs = Integer.parseInt(value); break;
                case "-xmx": xmx = value; break;
                case "-configs": selector = value; selectorGiven = true; break;
                case "-modes": modes = Arrays.asList(value.split(",")); break;
                case "-trials": trials = Integer.parseInt(value); break;
                case "-first-trial": firstTrial = Integer.parseInt(value); break;
                case "-loop-seed": loopSeed = Long.parseLong(value); break;
                case "-budget-seconds": budget = Double.parseDouble(value); break;
                case "-horizon": horizon = Double.parseDouble(value); break;
                case "-summarise": summarise = value; break;
                case "-compare": compare = value; break;
                case "-defaults": defaults = Boolean.parseBoolean(value); break;
                case "-workload": workload = value; break;
                case "-heldout-details": heldoutDetails = Boolean.parseBoolean(value); break;
                default:
                    if (new ScenarioOptions().parse(args[i], value)) { scenario.add(args[i]); scenario.add(value); }
                    else if (FaultBench.parseSetting(new FaultBench.Settings(), args[i], value)) { settings.add(args[i]); settings.add(value); }
                    else throw new IllegalArgumentException("Invalid option: " + args[i]);
            }
        }

        if (summarise != null)
        {
            List<Record> records = readAll(summarise);
            summarise(records, horizon).forEach(System.out::println);
            if (compare != null)
            {
                System.out.println();
                compare(readAll(compare), records, horizon).forEach(System.out::println);
            }
            return;
        }

        for (String mode : modes) FaultBench.Mode.valueOf(mode);
        // the bench set: main (BENCH_OPTIONS, keys 1) or keys2 (BENCH_KEYS2_OPTIONS, by default on @keys2; Track A R67)
        String defaultOptions;
        switch (workload)
        {
            case "main": defaultOptions = DEFAULT_OPTIONS; break;
            case "keys2": defaultOptions = ScenarioOptions.BENCH_KEYS2_OPTIONS; if (!selectorGiven) selector = "@keys2"; break;
            default: throw new IllegalArgumentException("-workload main|keys2: " + workload);
        }
        String baseArgs = ((defaults ? defaultOptions + ' ' : "") + String.join(" ", scenario)).trim()
                          + " -budget-seconds " + budget + (settings.isEmpty() ? "" : ' ' + String.join(" ", settings));
        List<String> configs = FaultBench.select(selector);

        Path dir = Path.of(out);
        Files.createDirectories(dir);
        Path file = dir.resolve(TRIALS_FILE);
        Set<String> completed = new HashSet<>();
        for (Record record : read(file)) completed.add(record.unit.key());

        // trials outermost, so that an interrupted run has covered every configuration evenly
        ConcurrentLinkedQueue<Unit> queue = new ConcurrentLinkedQueue<>();
        for (int trial = firstTrial ; trial < firstTrial + trials ; ++trial)
        {
            for (String name : configs)
            {
                String unitArgs = baseArgs + (FaultBench.config(name).options.isEmpty() ? "" : ' ' + FaultBench.config(name).options);
                for (String mode : modes)
                {
                    Unit unit = new Unit(name, mode, trial, loopSeed, unitArgs);
                    if (!completed.contains(unit.key())) queue.add(unit);
                }
            }
        }

        int total = queue.size();
        jobs = Math.max(1, Math.min(jobs, total));
        System.out.printf("ParallelBench: %d trials to run (%d already in %s) on %d workers, at most %.0f minutes; options: %s%n",
                          total, completed.size(), file, jobs, Math.ceil((double) total / jobs) * budget / 60, baseArgs);

        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        String logback = System.getProperty("logback.configurationFile", "directed-bench-logback.xml");
        // without a quiet configuration, logback logs every run verbosely (several MB per second per worker), which
        // also costs CPU time that counts against each trial's budget
        if (ParallelBench.class.getClassLoader().getResource(logback) == null && !new File(logback).exists())
            throw new IllegalStateException("Logging configuration " + logback + " not found (build test resources, e.g. with gradle testClasses)");
        List<String> command = List.of(java, "-Xmx" + xmx, "-XX:+UseSerialGC", "-Dlogback.configurationFile=" + logback,
                                       "-cp", System.getProperty("java.class.path"), FaultBench.class.getName(), "-worker");
        Results results = new Results(file, total);
        List<Worker> workers = new ArrayList<>();
        for (int i = 0 ; i < jobs ; ++i)
        {
            Worker worker = new Worker(i, command, dir.resolve("worker-" + i + ".log").toFile(), queue, results);
            workers.add(worker);
            worker.start();
        }
        for (Worker worker : workers) worker.join();

        List<String> summary = new ArrayList<>(summarise(read(file), horizon));
        Files.write(dir.resolve("summary.txt"), summary, StandardCharsets.UTF_8);
        System.out.println();
        summary.forEach(System.out::println);
    }
}
