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

package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import accord.test.impl.directed.schedule.Schedule.Fate;
import accord.test.impl.directed.schedule.Schedule.Options;
import accord.utils.RandomSource;

/**
 * Meta-randomisation of the schedule generator (swarm testing, Groce et al., ISSTA 2012): a run first draws the
 * parameters it draws its schedule with, rather than every run using the same fixed {@link Options}.
 *
 * A {@link SelectionModel}, chosen per run, decides which {@link Feature}s of the vocabulary the run uses at all (so
 * that features that suppress a fault, e.g. a second late reply that changes which quorum forms first, are absent
 * from some runs, rather than present at a fixed density in nearly all), and for those it uses, at what density.
 * (The order models, uniform or windowed positions, and the SELECTION group of stances, selectors and relations went
 * with the positions vocabulary in track-A-nopos.)
 *
 * With {@link Options#metaChance} 0 (the default) nothing is drawn, so schedules are unchanged. The parameters a run
 * drew are kept with its schedule ({@link Schedule#meta}, in its text form), so that mutations of an explicit schedule
 * use them, and a run's report shows them.
 */
public final class Meta
{
    /** how many instances of a feature a run may have, which decides how its chance is drawn when it is on */
    enum Scope
    {
        /** once per run: on means present (chance 1) */
        RUN,
        /** a few times per run (per transaction, recovery, coordinator or fault): on means a chance uniform in [0.25, 1] */
        FEW,
        /**
         * as {@link #FEW}, but off means the base chance rather than 0: for the recovery structure, which (almost) every
         * fault of the protocol's correctness arguments needs, so that runs without any recovery are no more common than
         * without meta-randomisation (omitting both crashes and competing recoveries left ~40% of two-transaction runs
         * with no recovery at all, vs 12.5%, and halved the activation rates of most recovery faults)
         */
        CORE,
        /** a category of a distribution (a round's fate): on means a weight of its default times 2^U[-2,2], off 0 */
        CATEGORY
    }

    /** groups of features switched together by {@link SelectionModel#GROUPS} */
    public enum Group { FAILURES, TIMEOUTS, RECOVERIES }

    /** the aspects of the vocabulary that a run may use or not */
    public enum Feature
    {
        CRASH(Scope.CORE, Group.FAILURES, (o, c) -> o.coordinatorCrashChance = c, o -> o.coordinatorCrashChance),
        RECOVERY_CRASH(Scope.CORE, Group.FAILURES, (o, c) -> o.firstRecoveryCrashChance = c, o -> o.firstRecoveryCrashChance),
        FAULTS(Scope.RUN, Group.FAILURES, (o, c) -> o.faultChance = c, o -> o.faultChance),
        HEAL(Scope.FEW, Group.FAILURES, (o, c) -> o.healChance = c, o -> o.healChance),
        DROP_FATE(Scope.CATEGORY, Group.FAILURES, (o, c) -> o.fateWeights[Fate.DROP.ordinal()] = c, o -> o.fateWeights[Fate.DROP.ordinal()]),
        FAIL_FATE(Scope.CATEGORY, Group.FAILURES, (o, c) -> o.fateWeights[Fate.FAIL.ordinal()] = c, o -> o.fateWeights[Fate.FAIL.ordinal()]),
        LOCAL_TIMEOUTS(Scope.FEW, Group.TIMEOUTS, (o, c) -> o.localTimeoutChance = c, o -> o.localTimeoutChance),
        COMPETING_RECOVERY(Scope.CORE, Group.RECOVERIES, (o, c) -> o.competingRecoveryChance = c, o -> o.competingRecoveryChance),
        SECOND_RECOVERY(Scope.CORE, Group.RECOVERIES, (o, c) -> o.secondRecoveryChance = c, o -> o.secondRecoveryChance),
        WAITING(Scope.FEW, Group.RECOVERIES, (o, c) -> o.waitingChance = c, o -> o.waitingChance),
        /** interleaved recoveries (see {@link Schedule#interleaveRecoveries}; last, so that earlier features' draws are unchanged) */
        CROSS_RECOVERY(Scope.RUN, Group.RECOVERIES, (o, c) -> o.crossRecoveryChance = c, o -> o.crossRecoveryChance);

        final Scope scope;
        final Group group;
        final BiConsumer<Options, Float> set;
        final Function<Options, Float> get;

        Feature(Scope scope, Group group, BiConsumer<Options, Float> set, Function<Options, Float> get)
        {
            this.scope = scope;
            this.group = group;
            this.set = set;
            this.get = get;
        }
    }

    /** how a run selects the features it uses */
    public enum SelectionModel
    {
        /** the base options, unchanged */
        DEFAULTS,
        /** each feature on with a chance p, itself uniform in [0.2, 0.8] per run */
        COINS,
        /** a uniformly random subset of k features, k uniform in [0, n] */
        SUBSET,
        /** each {@link Group} on or off (as a whole) with chance 0.5 */
        GROUPS
    }

    public SelectionModel selection;
    /** the features the run uses (for {@link SelectionModel#DEFAULTS}, those the base options use) */
    public final Set<Feature> on = EnumSet.noneOf(Feature.class);
    /** the options the run's schedule is drawn with (and mutated with) */
    public Options options;

    /**
     * Draw a run's parameters
     * @param base the options to meta-randomise: its {@link Options#metaModels} and {@link Options#metaExclude}
     *             restrict the models and features (excluded features keep base's values)
     */
    public static Meta random(RandomSource random, Options base)
    {
        Meta meta = new Meta();
        meta.selection = base.metaModels[random.nextInt(base.metaModels.length)];
        Options o = base.copy();
        o.metaChance = 0;
        meta.options = o;

        List<Feature> features = new ArrayList<>();
        for (Feature feature : Feature.values())
            if (!base.metaExclude.contains(feature)) features.add(feature);

        switch (meta.selection)
        {
            default: throw new AssertionError();
            case DEFAULTS:
                for (Feature feature : Feature.values())
                    if (feature.get != null && feature.get.apply(o) > 0) meta.on.add(feature);
                return meta;
            case COINS:
            {
                float p = 0.2f + 0.6f * random.nextFloat();
                for (Feature feature : features)
                    if (random.decide(p)) meta.on.add(feature);
                break;
            }
            case SUBSET:
            {
                int k = random.nextInt(features.size() + 1);
                List<Feature> pool = new ArrayList<>(features);
                for (int i = 0 ; i < k ; ++i)
                    meta.on.add(pool.remove(random.nextInt(pool.size())));
                break;
            }
            case GROUPS:
            {
                Set<Group> groups = EnumSet.noneOf(Group.class);
                for (Group group : Group.values())
                    if (Schedule.coin(random, base.metaGroupChance)) groups.add(group);
                for (Feature feature : features)
                    if (groups.contains(feature.group)) meta.on.add(feature);
                break;
            }
        }
        for (Feature feature : features)
            redraw(random, o, base, feature, meta.on.contains(feature));
        return meta;
    }

    /** set the options' parameters for the feature, as on or off */
    static void redraw(RandomSource random, Options o, Options base, Feature feature, boolean on)
    {
        switch (feature.scope)
        {
            default: throw new AssertionError();
            case RUN:
                feature.set.accept(o, on ? 1f : 0f);
                break;
            case FEW:
                feature.set.accept(o, on ? 0.25f + 0.75f * random.nextFloat() : 0f);
                break;
            case CORE:
                feature.set.accept(o, on ? 0.25f + 0.75f * random.nextFloat() : feature.get.apply(base));
                break;
            case CATEGORY:
            {
                float weight = feature.get.apply(base);
                if (weight <= 0) weight = 0.15f;
                feature.set.accept(o, on ? weight * (float) Math.pow(2, 4 * random.nextDouble() - 2) : 0f);
                break;
            }
        }
    }

    /*
     * Text form (a line of Schedule's): meta selection=<model> on=<features> <options>
     */

    public String toText()
    {
        StringBuilder sb = new StringBuilder("meta selection=").append(selection).append(" on=");
        boolean first = true;
        for (Feature feature : on)
        {
            if (!first) sb.append(',');
            sb.append(feature);
            first = false;
        }
        Options o = options;
        sb.append(" crash=").append(o.coordinatorCrashChance)
          .append(" secondRecovery=").append(o.secondRecoveryChance)
          .append(" competingRecovery=").append(o.competingRecoveryChance)
          .append(" recoveryCrash=").append(o.firstRecoveryCrashChance)
          .append(" waiting=").append(o.waitingChance)
          .append(" fates=").append(floats(o.fateWeights))
          .append(" faults=").append(o.faultChance)
          .append(" maxFaults=").append(o.maxFaults)
          .append(" heal=").append(o.healChance)
          .append(" targets=").append(floats(o.targetWeights))
          .append(" localTimeouts=").append(o.localTimeoutChance)
          .append(" crossRecovery=").append(o.crossRecoveryChance)
          ;
        return sb.toString();
    }

    static Meta parse(String[] tokens)
    {
        Meta meta = new Meta();
        // (the unprinted options are the defaults, as a drawn meta schedule's are at the defaults)
        Options o = new Options();
        meta.options = o;
        for (int i = 1 ; i < tokens.length ; ++i)
        {
            String token = tokens[i];
            int eq = token.indexOf('=');
            String key = eq < 0 ? token : token.substring(0, eq), value = eq < 0 ? "" : token.substring(eq + 1);
            switch (key)
            {
                default: throw new IllegalArgumentException("unknown " + key);
                case "selection": meta.selection = SelectionModel.valueOf(value); break;
                case "on": for (String f : value.split(",")) if (!f.isEmpty()) meta.on.add(Feature.valueOf(f)); break;
                case "crash": o.coordinatorCrashChance = Float.parseFloat(value); break;
                case "secondRecovery": o.secondRecoveryChance = Float.parseFloat(value); break;
                case "competingRecovery": o.competingRecoveryChance = Float.parseFloat(value); break;
                case "recoveryCrash": o.firstRecoveryCrashChance = Float.parseFloat(value); break;
                case "waiting": o.waitingChance = Float.parseFloat(value); break;
                case "fates": o.fateWeights = parseFloats(value); break;
                case "faults": o.faultChance = Float.parseFloat(value); break;
                case "maxFaults": o.maxFaults = Integer.parseInt(value); break;
                case "heal": o.healChance = Float.parseFloat(value); break;
                case "targets": o.targetWeights = parseFloats(value); break;
                case "localTimeouts": o.localTimeoutChance = Float.parseFloat(value); break;
                case "crossRecovery": o.crossRecoveryChance = Float.parseFloat(value); break;
            }
        }
        if (meta.selection == null)
            throw new IllegalArgumentException("meta needs a selection model");
        return meta;
    }

    private static String floats(float[] values)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0 ; i < values.length ; ++i)
        {
            if (i > 0) sb.append(':');
            sb.append(values[i]);
        }
        return sb.toString();
    }

    private static float[] parseFloats(String value)
    {
        String[] split = value.split(":");
        float[] values = new float[split.length];
        for (int i = 0 ; i < split.length ; ++i)
            values[i] = Float.parseFloat(split[i]);
        return values;
    }

    /** a short description, for reports */
    @Override
    public String toString()
    {
        return "meta " + selection + ' ' + on;
    }
}
