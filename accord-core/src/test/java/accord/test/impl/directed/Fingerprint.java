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
import javax.annotation.Nullable;

import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * Checks that a change to the harness preserves behaviour: runs a fixed corpus of genomes and prints, for each run, the
 * number of its decisions and hashes of their actions and of their reasons, a hash of its features and abstract
 * states, and its outcome; for each corpus, the totals of its outcomes, fault activations and decision reasons; and
 * then two combined hashes. Diff the output (lines prefixed {@code FINGERPRINT}) before and after a change.
 *
 * The corpora are: narrow (1 key) and 2 key scenarios, and scenarios with competing recoveries, across several fault
 * configurations; the {@link KnownDetections}; short guided, graph and explore searches; and a few wide scenarios.
 * Then the schedule director's corpora, its known detections, and the features no other line exercises
 * ({@link FeatureCoverage}: {@code features}; {@code features-positions} went with the positions model), each with a
 * combined line of its own.
 *
 * A change that only describes decisions differently (i.e. changes the reason of a decision, see
 * {@link DirectedSimulation.Decision#action}) changes {@code reasons=} and the {@code FINGERPRINT-REASONS} lines,
 * and so the {@code combined} hash, but not the {@code actions} hash. A change that preserves behaviour preserves both.
 * The corpus depends on the protocol implementation too, so compare builds that differ only in the harness.
 *
 * Usage: Fingerprint [-runs N (per narrow, 2 key or competing configuration; default 200)]
 *                    [-wide N (per wide configuration; default 8)] [-search N (per search mode; default 150)]
 */
public class Fingerprint
{
    static final String NARROW = "-keys 1 -ops 1-2 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 30";
    static final String NARROW_2_KEYS = "-keys 2 -ops 1-2 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 30";
    static final String COMPETING = NARROW + " -competing-recoveries 1";
    static final String WIDE = "-votes 0.3 -gates 0.3 -max-run-seconds 30";

    static final String[] NARROW_CONFIGS = { "control", "instability", "discard-preaccept-deps", "medium-path-quorum", "privileged-coord-wp",
                                             "stable-fast-ignore-promised", "privileged-commit-fail-stable" };
    static final String[] NARROW_2_KEY_CONFIGS = { "control", "not-accept-precommitted", "privileged-multi-key" };
    static final String[] COMPETING_CONFIGS = { "control", "privileged-ignore-coord-deps" };
    static final String[] WIDE_CONFIGS = { "control", "random" };
    /** the seeds of the corpora that {@link FeatureCoverage} takes prefixes of */
    static final long NARROW_SEED = 17, COMPETING_SEED = 43, SCHEDULE_SEED = 47, SCHEDULE_KEYS2_SEED = 53, SCHEDULE_GUIDED_SEED = 59, SCHEDULE_ARRIVALS_SEED = 61;

    /**
     * Genomes selected from scans of thousands of seeds, because they reach steering that the random corpora rarely
     * reach (e.g. 7 of 4000 2 key genomes run {@code waiting precommit}). Each is run with configurations with and
     * without the relevant fault, so that the steering runs to completion in some.
     */
    static class Selected
    {
        final String name;
        final String options;
        final String[] configs;
        final String[] lineages;

        Selected(String name, String options, String[] configs, String ... lineages)
        {
            this.name = name;
            this.options = options;
            this.configs = configs;
            this.lineages = lineages;
        }
    }

    static final Selected[] SELECTED = {
        // Scenario.runWaitingProgressLog: "waiting invalidate" and "waiting precommit" (the first 7 run both)
        new Selected("waiting", NARROW_2_KEYS, new String[] { "not-accept-precommitted", "control" },
                     "7447148520029926653", "-3922166055782897085", "8895511196808771856", "-3928132351919778291",
                     "-4359304052813251360", "-8395542829473669965", "-6935820641704873143",
                     "-7279416765531287332", "-7733229070356754196", "1562151725276603203", "-3500035379234327235",
                     "-4735355670189273857"),
        // Scenario.shouldYieldOnTimeout: "local execute timeout" (a held final PreAcceptOk, see Plan#holdsFinalPreAcceptReply)
        new Selected("late-fast-path", NARROW, new String[] { "stable-fast-ignore-promised", "privileged-commit-fail-stable", "medium-path-quorum-fixed" },
                     "-261360474278675284", "-3158014639045352392", "-3161375629610781429", "-3723333530907776056",
                     "-4844817175199124026", "-5200158311009483669", "-628083882540962389", "-6519402085829142759",
                     "-9037783060582840686", "1826847291976854015", "2082465658453019387", "2153591472160737052")
    };

    final List<String> lines = new ArrayList<>();
    /** a hash of every line, and of every line without the parts that depend on how decisions' reasons are described */
    long combined, actions;

    /* the corpus being run */
    String corpus;
    int corpusRuns;
    final Map<String, Integer> outcomes = new TreeMap<>();
    final Map<String, Long> reasons = new TreeMap<>();

    /**
     * Start a corpus of runs, applying the configuration (if any)
     */
    void begin(String corpus, @Nullable String config)
    {
        if (config != null)
            FaultBench.config(config).apply();
        FaultBench.takeActivations();
        this.corpus = corpus;
        corpusRuns = 0;
        outcomes.clear();
        reasons.clear();
    }

    void end()
    {
        add(String.format("FINGERPRINT-CORPUS %s runs=%d outcomes=%s activations=[%s]", corpus, corpusRuns, outcomes, FaultBench.takeActivations().trim()), "");
        add("FINGERPRINT-REASONS " + corpus, " " + reasons);
    }

    void random(String corpus, String config, String options, long seed, int runs)
    {
        begin(corpus + ':' + config, config);
        ScenarioOptions scenario = ScenarioOptions.fromArgs(options);
        RandomSource seeds = new DefaultRandom(seed);
        for (int i = 0 ; i < runs ; ++i)
            run(Genome.random(seeds.nextLong(), scenario), null, null);
        end();
    }

    void selected(Selected selected)
    {
        ScenarioOptions options = ScenarioOptions.fromArgs(selected.options);
        for (String config : selected.configs)
        {
            begin("selected-" + selected.name + ':' + config, config);
            for (String lineage : selected.lineages)
                run(Genome.parse(lineage, options), null, null);
            end();
        }
    }

    void known()
    {
        begin("known", null);
        for (KnownDetections.Detection detection : KnownDetections.FINGERPRINT)
            run(detection.apply(), null, detection.kind);
        end();
    }

    /** the schedule director's detections under generation 5, see {@link KnownDetections#SCHEDULE_DEFAULTS} */
    void knownSchedule()
    {
        begin("known-schedule", null);
        for (KnownDetections.Detection detection : KnownDetections.SCHEDULE_DEFAULTS)
            run(detection.apply(), null, detection.kind);
        end();
    }

    void search(String corpus, String config, Search search, int runs)
    {
        begin(corpus + ':' + config, config);
        for (int i = 0 ; i < runs ; ++i)
            run(search.next(), search, null);
        end();
    }

    /**
     * @param search if non-null, the search the genome is from, to notify of the outcome
     * @param expected if non-null, the expected outcome (an unexpected outcome is marked)
     */
    void run(Genome genome, @Nullable Search search, @Nullable String expected)
    {
        DirectedBurn.Result result = new DirectedBurn.Result(true);
        String outcome = FaultBench.outcome(genome, result);
        if (search != null)
        {
            if (outcome.equals("passed")) search.record(genome, result);
            else if (outcome.equals("limit")) search.exceededBudget(genome);
        }

        ++corpusRuns;
        outcomes.merge(outcome, 1, Integer::sum);
        result.reasons.forEach((reason, count) -> reasons.merge(reason, (long) count, Long::sum));
        add(String.format("FINGERPRINT %s %s decisions=%d actions=%08x features=%016x states=%016x %s%s",
                          corpus, genome.lineage, result.decisions, result.actionHash,
                          hashFeatures(result.features), hashStates(result.stepStates), outcome,
                          expected == null || expected.equals(outcome) ? "" : " UNEXPECTED(expected " + expected + ')'),
            String.format(" reasons=%08x", result.reasonHash));
    }

    /**
     * @param action the part of the line that does not depend on how decisions' reasons are described
     * @param reasons the remainder of the line
     */
    private void add(String action, String reasons)
    {
        String line = action + reasons;
        lines.add(line);
        combined = combined * 31 + line.hashCode();
        actions = actions * 31 + action.hashCode();
    }

    static long hashFeatures(Map<String, Long> features)
    {
        long hash = 0;
        for (Map.Entry<String, Long> e : features.entrySet())
            hash = hash * 31 + e.getKey().hashCode() * 17L + e.getValue();
        return hash;
    }

    static long hashStates(List<AbstractStates.Step> steps)
    {
        long hash = 0;
        for (AbstractStates.Step step : steps)
            hash = (hash * 31 + step.call) * 31 + step.stateHash * 7 + step.interest;
        return hash;
    }

    public static void main(String[] args)
    {
        int runs = 200, wideRuns = 8, searchRuns = 150;
        // (options appended to the schedule director's corpora, e.g. legacy mechanics, to check that they replay the old schedule Fingerprint)
        String scheduleArgs = "";
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                default: throw new IllegalArgumentException("Invalid option: " + args[i]);
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-wide": wideRuns = Integer.parseInt(args[i + 1]); break;
                case "-search": searchRuns = Integer.parseInt(args[i + 1]); break;
                case "-schedule-args": scheduleArgs = " " + args[i + 1]; break;
            }
        }

        Fingerprint fingerprint = new Fingerprint();
        for (String config : NARROW_CONFIGS)
            fingerprint.random("narrow", config, NARROW, NARROW_SEED, runs);

        fingerprint.known();

        ScenarioOptions narrow = ScenarioOptions.fromArgs(NARROW);
        fingerprint.search("guided", "instability", new GuidedSearch(new DefaultRandom(19), narrow, new FeatureCounts()), searchRuns);
        GuidedSearch features = new GuidedSearch(new DefaultRandom(29), narrow, new FeatureCounts());
        fingerprint.search("graph", "instability", new GraphSearch(new DefaultRandom(31), features), searchRuns);
        fingerprint.search("explore", "instability", Search.explore(new DefaultRandom(37), narrow, 5, 3, new FeatureCounts()), searchRuns);

        for (String config : WIDE_CONFIGS)
            fingerprint.random("wide", config, WIDE, 23, wideRuns);

        for (String config : NARROW_2_KEY_CONFIGS)
            fingerprint.random("keys2", config, NARROW_2_KEYS, 41, runs);

        for (String config : COMPETING_CONFIGS)
            fingerprint.random("competing", config, COMPETING, COMPETING_SEED, runs);

        for (Selected selected : SELECTED)
            fingerprint.selected(selected);

        // the schedule director's corpus, hashed separately so that the baseline above is independent of it
        Fingerprint scheduled = new Fingerprint();
        for (String config : NARROW_CONFIGS)
            scheduled.random("schedule", config, NARROW + " -director schedule" + scheduleArgs, SCHEDULE_SEED, runs);
        for (String config : NARROW_2_KEY_CONFIGS)
            scheduled.random("schedule-keys2", config, NARROW_2_KEYS + " -director schedule" + scheduleArgs, SCHEDULE_KEYS2_SEED, runs / 2);
        // guided search over schedules (keyed mutations, configuration mutations and crossovers; plans/archive/REFACTOR_PLAN.md, stage 4),
        // with and without arrival features
        scheduled.search("schedule-guided", "instability", new GuidedSearch(new DefaultRandom(SCHEDULE_GUIDED_SEED), ScenarioOptions.fromArgs(NARROW + " -director schedule" + scheduleArgs), new FeatureCounts()), searchRuns);
        scheduled.search("schedule-guided-arrivals", "instability", new GuidedSearch(new DefaultRandom(SCHEDULE_ARRIVALS_SEED), ScenarioOptions.fromArgs(NARROW + " -director schedule -arrival-features true" + scheduleArgs), new FeatureCounts()), searchRuns);

        // the schedule director's known detections, hashed apart so that both baselines above are independent of them
        Fingerprint knownSchedule = new Fingerprint();
        knownSchedule.knownSchedule();

        // the features no line above exercises (FeatureCoverage), hashed apart so that the lines above are independent of
        // them
        Fingerprint featureRuns = new Fingerprint();
        for (FeatureCoverage.Item item : FeatureCoverage.ITEMS)
        {
            if (item.line != null) continue;
            Fingerprint into = featureRuns;
            if (item.search) into.search("features-" + item.id, item.config, item.newSearch(ScenarioOptions.fromArgs(item.options)), item.runs);
            else into.random("features-" + item.id, item.config, item.options, item.seed, item.runs);
        }
        featureRuns.begin("features-conformance", null);
        for (KnownDetections.Detection detection : KnownDetections.CONFORMANCE)
            featureRuns.run(detection.apply(), null, detection.kind);
        featureRuns.end();

        for (String line : fingerprint.lines)
            System.out.println(line);
        for (String line : scheduled.lines)
            System.out.println(line);
        for (String line : featureRuns.lines)
            System.out.println(line);
        System.out.printf("FINGERPRINT combined %016x actions %016x over %d lines%n", fingerprint.combined, fingerprint.actions, fingerprint.lines.size());
        System.out.printf("FINGERPRINT schedule combined %016x actions %016x over %d lines%n", scheduled.combined, scheduled.actions, scheduled.lines.size());
        System.out.printf("FINGERPRINT known-schedule combined %016x actions %016x over %d lines%n", knownSchedule.combined, knownSchedule.actions, knownSchedule.lines.size());
        System.out.printf("FINGERPRINT features combined %016x actions %016x over %d lines%n", featureRuns.combined, featureRuns.actions, featureRuns.lines.size());
        System.exit(0);
    }
}
