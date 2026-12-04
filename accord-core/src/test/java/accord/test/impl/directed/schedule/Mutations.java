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
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import accord.test.impl.directed.schedule.Schedule.FaultGenes;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;
import accord.test.impl.directed.schedule.Schedule.LocalTimeoutGenes;
import accord.test.impl.directed.schedule.Schedule.Options;
import accord.test.impl.directed.schedule.Schedule.Fate;
import accord.utils.RandomSource;

/**
 * Keyed mutations of a {@link Schedule}, for guided search (plans/archive/REFACTOR_PLAN.md, stage 4): the operator library.
 *
 * Each operator redraws one aspect of a schedule at one scope (a flow's crash, a recovery's placement or entry
 * point, a node fault, a round's genes, an anchor, ...) the way {@link Schedule#random} or the engine's keyed draws
 * draw it, so that a mutated schedule stays within the generator's vocabulary (and its options: e.g. local timeouts
 * are mutated only if the options draw them). Since the re-baselining (R-simplify.md P1) every operator edits a gene
 * the interleaving model reads. Drawing a whole schedule afresh is the coarsest operator: directed search is guided
 * search that only uses it.
 *
 * Also {@link #crossover}: a child of two schedules, combining their transactions or their flows.
 *
 * Genes are keyed (by flow label, slot and kind), not positional, so a mutation keeps its meaning across runs.
 */
public final class Mutations
{
    private Mutations() {}

    /** the operators, each redrawing one aspect of a schedule at one scope */
    public enum Operator
    {
        /** crash a flow at a newly drawn point, or not at all */
        CRASH(1),
        /** add or remove a coordinator's LocalExecute timeout (only if the options draw them) */
        LOCAL_TIMEOUT(0.5f),
        /** add, redraw or remove a node fault (only if the options draw them) */
        FAULT(1),
        /** add or remove a transaction's last recovery */
        RECOVERY(1),
        /** add or remove a transaction's Waiting fetch */
        WAITING(0.5f),
        /** redraw a recovery's entry point: its quantile (see {@link FlowGenes#entryDraw}; R-simplify.md O8) */
        RECOVERY_START(0.5f),
        /** redraw where a recovery starts: its placement role, index and entry quantile (see {@link FlowGenes#place}), or the shard a direct Invalidate is given */
        PLACEMENT(0.5f),
        /*
         * Redraws of the director's seeded draws (see Schedule#salts), only with the draw's
         * seed set; kept last, as they weigh nothing otherwise
         */
        /** redraw the positions of a transaction's scheduled progress log runs */
        PROGRESS_LOG_DRAW(0.5f),
        /** redraw whether a crashing flow's crash takes its node down, and its heal (only with {@link Options#crashNodeChance}) */
        CRASH_NODE(0.5f),
        /** redraw a transaction's coordinator role and index  */
        COORDINATOR(0.5f),
        /** redraw a transaction's votes (only under SCHEDULE) */
        VOTES(0.5f),
        /** redraw one shard's electorate gene (only under SCHEDULE) */
        ELECTORATE(0.5f),
        /** redraw the source ranks of a transaction's coordinations of one kind (a new salt for {@code src:T<op>.<KIND>}; under {@link Schedule.SourceChoice#SORTER}, see {@link Sources}) */
        SOURCE_DRAW(0.5f),
        /*
         * The interleaving model's operators (R-interleaving.md 4.9): each materialises a
         * keyed draw as an explicit line first, then changes one field, so that a mutation moves one protocol threshold
         */
        /** one round's genes: its cut level one step on the ladder (or its fraction, or its cut seed), fate, order seed, mode (or mode seed), or reply level one step */
        LV_ROUND(3),
        /** one flow's anchor: its level one step, its kind one step, its side, or its scope */
        LV_ANCHOR(1),
        /** one recovery's suspect feature: on, off, or a variant */
        LV_SUSPECT(0.5f),
        /** one (S, P) level override ({@code cu.}): a catch-up, composition or reply catch-up level of one earlier round set at one round */
        LV_LEVEL(1),
        /** one crashing flow's crash reply level ({@link Schedule#crashReplyWeights}): one step on the ladder */
        LV_CRASH(0.5f);

        final float weight;

        Operator(float weight)
        {
            this.weight = weight;
        }
    }

    /**
     * Apply one or more operators (as {@code Genome.mutate} applies one or more structural mutations)
     * @return the names of the operators applied
     */
    /*
     * The mutation operators' internal chances (named in Track R's review, proposal 10, at the values they had; the
     * operators' equal-odds choices stay coins). They act on the search, not on the generator's distribution.
     */
    /** the chance a mutation applies more operators than one, and the most extra operators then (uniform) */
    static final float MORE_OPERATORS_CHANCE = 0.3f;
    static final int MAX_MORE_OPERATORS = 3;
    /** CRASH: the chance a crashed flow's crash is removed */
    static final float UNCRASH_CHANCE = 0.3f;
    /** FAULT: the chance a fault is added (when there is room), else one is removed with {@link #REMOVE_FAULT_CHANCE}, else redrawn */
    static final float ADD_FAULT_CHANCE = 0.4f, REMOVE_FAULT_CHANCE = 0.3f;
    /** RECOVERY: with one recovery, the chance it is removed (rather than another added) */
    static final float REMOVE_RECOVERY_CHANCE = 0.5f;

    public static List<Operator> mutate(Schedule schedule, RandomSource random, int txnCount, Options options)
    {
        int count = 1 + (random.decide(MORE_OPERATORS_CHANCE) ? random.nextInt(MAX_MORE_OPERATORS) : 0);
        List<Operator> applied = new ArrayList<>();
        for (int i = 0 ; i < count ; ++i)
        {
            // an operator may not apply (e.g. no flow with slots), so draw again
            for (int attempt = 0 ; attempt < 16 ; ++attempt)
            {
                Operator operator = pick(random, options);
                if (apply(operator, schedule, random, txnCount, options))
                {
                    applied.add(operator);
                    break;
                }
            }
        }
        return applied;
    }

    private static Operator pick(RandomSource random, Options options)
    {
        return Schedule.pick(random, Operator.values(), weights(options));
    }

    /** @return each operator's weight under the options (indexed by ordinal): 0 where it is not enabled */
    public static float[] weights(Options options)
    {
        Operator[] operators = Operator.values();
        float[] weights = new float[operators.length];
        for (int i = 0 ; i < operators.length ; ++i) weights[i] = operators[i].weight;
        // (operators added later weigh nothing unless their options are enabled, so that mutations are otherwise as before them)
        if (options.progressLogChance <= 0) weights[Operator.PROGRESS_LOG_DRAW.ordinal()] = 0;
        if (options.crashNodeChance <= 0) weights[Operator.CRASH_NODE.ordinal()] = 0;
        if (options.voteChance <= 0) weights[Operator.VOTES.ordinal()] = 0;
        if (options.electorateChance <= 0) weights[Operator.ELECTORATE.ordinal()] = 0;
        if (options.sources != Schedule.SourceChoice.SORTER) weights[Operator.SOURCE_DRAW.ordinal()] = 0;
        if (options.suspectChance <= 0) weights[Operator.LV_SUSPECT.ordinal()] = 0;
        if (options.crashReplyWeights == null) weights[Operator.LV_CRASH.ordinal()] = 0;
        return weights;
    }

    /**
     * Apply the operator
     * @return false if it does not apply to the schedule (or its options)
     */
    public static boolean apply(Operator operator, Schedule s, RandomSource random, int txnCount, Options options)
    {
        switch (operator)
        {
            default: throw new AssertionError(operator);
            case LV_ROUND: return levelsRound(s, random);
            case LV_ANCHOR: return levelsAnchor(s, random);
            case LV_SUSPECT: return levelsSuspect(s, random);
            case LV_LEVEL: return levelsLevel(s, random);
            case LV_CRASH: return levelsCrash(s, random);
            case SOURCE_DRAW:
            {
                if (s.sources != Schedule.SourceChoice.SORTER) return false;
                Sources.Kind[] kinds = Sources.Kind.values();
                s.salts.put("src:T" + random.nextInt(txnCount) + "." + kinds[random.nextInt(kinds.length)], random.nextLong() | 1);
                return true;
            }
            case COORDINATOR:
            {
                if (s.txnConfig == null || s.txnConfig.isEmpty()) return false;
                ScheduleConfig.TxnConfig config = s.txnConfig.get(random.nextInt(s.txnConfig.size()));
                config.coordinatorRole = Schedule.pick(random, Roles.COORDINATOR.values(), options.coordinatorRoleWeights);
                config.coordinatorIndex = random.nextInt(1 << 16);
                return true;
            }
            case VOTES:
            {
                if (s.txnConfig == null || s.txnConfig.isEmpty()) return false;
                ScheduleConfig.drawVotes(random, options, s.txnConfig.get(random.nextInt(s.txnConfig.size())));
                return true;
            }
            case ELECTORATE:
            {
                if (s.electorates == null) return false;
                int[] read = options.electorateEdit == Schedule.ElectorateEdit.READ ? s.electorateEntriesRead : null;
                int entry = read != null && read.length > 0 ? read[random.nextInt(read.length)] : random.nextInt(s.electorates.length);
                s.electorates[entry] = ScheduleConfig.drawElectorate(random, options);
                return true;
            }
            case CRASH_NODE:
            {
                if (options.crashNodeChance <= 0) return false;
                List<FlowGenes> crashing = new ArrayList<>();
                for (FlowGenes flow : s.flows)
                    if (flow.crashAfter >= 0) crashing.add(flow);
                if (crashing.isEmpty()) return false;
                Schedule.drawCrashNode(random, options, crashing.get(random.nextInt(crashing.size())));
                return true;
            }
            case PROGRESS_LOG_DRAW:
            {
                if (s.progressLogSeed == 0) return false;
                s.salts.put("plog:T" + random.nextInt(txnCount), random.nextLong() | 1);
                return true;
            }
            case CRASH:
            {
                List<FlowGenes> crashable = new ArrayList<>();
                for (FlowGenes flow : s.flows)
                    if (flow.type != FlowType.WAITING) crashable.add(flow);
                if (crashable.isEmpty()) return false;
                FlowGenes flow = crashable.get(random.nextInt(crashable.size()));
                if (flow.crashAfter >= 0 && random.decide(UNCRASH_CHANCE)) flow.crashAfter = -1;
                else Schedule.crash(random, flow);
                return true;
            }
            case LOCAL_TIMEOUT:
            {
                if (options.localTimeoutChance <= 0) return false;
                List<FlowGenes> coords = flowsOfType(s, FlowType.COORD);
                if (coords.isEmpty()) return false;
                FlowGenes flow = coords.get(random.nextInt(coords.size()));
                if (flow.localTimeouts != null)
                {
                    flow.localTimeouts = null;
                }
                else
                {
                    LocalTimeoutGenes timeout = new LocalTimeoutGenes();
                    timeout.type = "ExecuteTxn.LocalExecute";
                    flow.localTimeouts = new ArrayList<>(List.of(timeout));
                }
                return true;
            }
            case FAULT:
            {
                if (options.faultChance <= 0) return false;
                if (s.faults.isEmpty() || (s.faults.size() < options.maxFaults && random.decide(ADD_FAULT_CHANCE)))
                {
                    s.faults.add(Schedule.fault(random, options, txnCount));
                }
                else if (random.decide(REMOVE_FAULT_CHANCE))
                {
                    s.faults.remove(random.nextInt(s.faults.size()));
                }
                else
                {
                    // redraw one fault's target, or its heal (its anchor: LV_ANCHOR)
                    int i = random.nextInt(s.faults.size());
                    FaultGenes redrawn = Schedule.fault(random, options, txnCount);
                    FaultGenes fault = s.faults.get(i);
                    if (random.nextBoolean()) redrawn.heal = fault.heal;
                    else { fault.heal = redrawn.heal; redrawn = fault; }
                    s.faults.set(i, redrawn);
                }
                return true;
            }
            case RECOVERY:
            {
                int op = random.nextInt(txnCount);
                FlowGenes coord = flowOf(s, op, FlowType.COORD, 0);
                if (coord == null) return false;
                List<FlowGenes> recs = flowsOf(s, op, FlowType.REC);
                if (!recs.isEmpty() && (recs.size() >= 2 || random.decide(REMOVE_RECOVERY_CHANCE)))
                {
                    FlowGenes last = recs.get(recs.size() - 1);
                    s.flows.remove(last);
                }
                else
                {
                    FlowGenes rec = Schedule.flow(op, FlowType.REC, recs.size() + 1);
                    Schedule.drawStartGenes(random, options, rec, txnCount);
                    insertAfterOp(s, op, rec, FlowType.WAITING);
                }
                return true;
            }
            case WAITING:
            {
                int op = random.nextInt(txnCount);
                FlowGenes coord = flowOf(s, op, FlowType.COORD, 0);
                if (coord == null) return false;
                List<FlowGenes> waiting = flowsOf(s, op, FlowType.WAITING);
                if (!waiting.isEmpty()) s.flows.removeAll(waiting);
                else insertAfterOp(s, op, Schedule.flow(op, FlowType.WAITING, 1), null);
                return true;
            }
            case RECOVERY_START:
            {
                List<FlowGenes> recs = flowsOfType(s, FlowType.REC);
                if (recs.isEmpty()) return false;
                FlowGenes flow = recs.get(random.nextInt(recs.size()));
                flow.entryPoint = null;
                flow.entryDraw = random.nextFloat();
                return true;
            }
            case PLACEMENT:
            {
                List<FlowGenes> recs = flowsOfType(s, FlowType.REC);
                if (recs.isEmpty()) return false;
                FlowGenes flow = recs.get(random.nextInt(recs.size()));
                if (random.nextBoolean()) flow.shardIndex = random.nextInt(1 << 16);
                else Schedule.drawPlace(random, options, flow, txnCount);
                return true;
            }
        }
    }






    /**
     * Restore the causality the generator respects, after positions were moved: each flow's chain (its start, then
     * the first part of each of its slots) in order; a recovery's start after its coordinator's first round and the
     * earlier recovery's start; a Waiting fetch's after its coordinator's start; a late part, late reply and probe
     * after what they follow; a crash between the chain's elements it falls between; a heal after its fault
     */
    // ---- the interleaving model's operators (R-interleaving.md 4.9) ----

    /** @return the keys of a flow's slot rounds (R's keys, as {@code RoundEngine.keyOf} names them at occurrence 0) */
    static List<String> slotKeys(FlowGenes flow)
    {
        List<String> keys = new ArrayList<>();
        String first = flow.type == Schedule.FlowType.COORD ? "PA" : flow.type == Schedule.FlowType.REC ? "BR" : null;
        if (first == null) return keys;
        keys.add(flow.label() + '/' + first + "#0");
        for (String kind : new String[] { "AC", "CM", "AP" }) keys.add(flow.label() + '/' + kind + "#0");
        return keys;
    }

    static Levels.RoundKind kindOfKey(String key)
    {
        int slash = key.lastIndexOf('/'), hash = key.lastIndexOf('#');
        if (slash < 0 || hash < slash)
        {
            // (a Round.key: <flow>:[<txn>:][b<ballot>:]<KIND>[#<n>])
            String kind = key.substring(key.lastIndexOf(':') + 1);
            return Levels.RoundKind.of(kind.indexOf('#') < 0 ? kind : kind.substring(0, kind.indexOf('#')));
        }
        String kind = key.substring(slash + 1, hash);
        switch (kind)
        {
            case "PA": return Levels.RoundKind.PRE_ACCEPT;
            case "AC": return Levels.RoundKind.ACCEPT;
            case "CM": return Levels.RoundKind.COMMIT;
            case "AP": return Levels.RoundKind.APPLY;
            case "BR": return Levels.RoundKind.RECOVER;
            default: return Levels.RoundKind.AUX;
        }
    }

    private static @javax.annotation.Nullable String randomSlotKey(Schedule s, RandomSource random)
    {
        List<String> keys = new ArrayList<>();
        for (FlowGenes f : s.flows) keys.addAll(slotKeys(f));
        return keys.isEmpty() ? null : keys.get(random.nextInt(keys.size()));
    }

    /** @return the round's explicit genes, materialised from its keyed draw if it had none */
    static Schedule.RoundGenes materialise(Schedule s, String key)
    {
        Schedule.RoundGenes genes = s.roundGenes.get(key);
        if (genes == null)
            s.roundGenes.put(key, genes = s.drawnRoundGenes(key, kindOfKey(key)));
        return genes;
    }

    /**
     * @return a copy of a delivery sequence with one local change: one intermediate segment's level one step on the
     *         reach ladder (kept strictly between its neighbours, else unchanged), one segment's u redrawn, or an
     *         intermediate segment added (a level not yet in it, u drawn) or removed
     */
    static List<Schedule.Segment> mutateSequence(List<Schedule.Segment> seq, RandomSource random)
    {
        List<Schedule.Segment> copy = new ArrayList<>();
        for (Schedule.Segment segment : seq) copy.add(new Schedule.Segment(segment.level, segment.u));
        int intermediate = copy.size() - 1;
        switch (random.nextInt(4))
        {
            case 0:
                if (intermediate > 0)
                {
                    int i = random.nextInt(intermediate);
                    int at = Levels.REACH.index(copy.get(i).level) + (random.nextBoolean() ? 1 : -1);
                    int lo = i == 0 ? 0 : Levels.REACH.index(copy.get(i - 1).level), hi = i + 1 < intermediate ? Levels.REACH.index(copy.get(i + 1).level) : Levels.REACH.size();
                    if (at > lo && at < hi) copy.get(i).level = Levels.REACH.at(at);
                    break;
                }
            case 1:
                copy.get(random.nextInt(copy.size())).u = random.nextFloat();
                break;
            case 2:
            {
                java.util.TreeMap<Integer, Schedule.Segment> byLevel = new java.util.TreeMap<>();
                for (int i = 0 ; i < intermediate ; ++i) byLevel.put(Levels.REACH.index(copy.get(i).level), copy.get(i));
                int level = 1 + random.nextInt(Levels.REACH.size() - 1);
                if (!byLevel.containsKey(level)) byLevel.put(level, new Schedule.Segment(Levels.REACH.at(level), random.nextFloat()));
                Schedule.Segment rest = copy.get(intermediate);
                copy.clear();
                copy.addAll(byLevel.values());
                copy.add(rest);
                break;
            }
            case 3:
                if (intermediate > 0) copy.remove(random.nextInt(intermediate));
                else copy.get(0).u = random.nextFloat();
                break;
        }
        return copy;
    }

    /** @return one step up or down the use's ladder (R-simplify.md P4), clamped */
    private static Levels.Level step(Levels.Level value, Levels.Ladder ladder, RandomSource random)
    {
        int i = ladder.index(value) + (random.nextBoolean() ? 1 : -1);
        return ladder.at(Math.max(0, Math.min(ladder.size() - 1, i)));
    }

    private static <E extends Enum<E>> E step(E value, E[] values, RandomSource random)
    {
        int i = value.ordinal() + (random.nextBoolean() ? 1 : -1);
        return values[Math.max(0, Math.min(values.length - 1, i))];
    }

    private static boolean levelsRound(Schedule s, RandomSource random)
    {
        String key = randomSlotKey(s, random);
        if (key == null) return false;
        mutateRound(s, key, random);
        return true;
    }

    /** one local change to a round's genes (materialised first): one field stepped or redrawn, as {@code LEVELS_ROUND} does to a random slot round (also used by FaultFunnels' round search) */
    public static void mutateRound(Schedule s, String key, RandomSource random)
    {
        Schedule.RoundGenes genes = materialise(s, key);
        // (the fields of the off-by-default round genes, R-gaps.md, only while their weights are set: with them off,
        //  the draw is as before)
        List<Runnable> extra = new ArrayList<>();
        Levels.RoundKind kind = kindOfKey(key);
        if (s.slowLevelWeights != null)
            extra.add(() -> {
                Levels.Level slow = step(genes.slow != null ? genes.slow : s.drawnSlow(key, kind), Levels.SLOW, random);
                genes.slow = slow == Levels.Level.FAST_EXCLUDED && kind != Levels.RoundKind.PRE_ACCEPT ? Levels.Level.ONE : slow;
            });
        if (s.timeoutDelayWeights != null)
            extra.add(() -> {
                int n = genes.timeoutEvents != null ? genes.timeoutEvents : s.drawnTimeout(key);
                genes.timeoutEvents = n == 0 ? 1 + random.nextInt(Schedule.TIMEOUT_EVENTS) : random.nextBoolean() ? 0 : Math.max(1, Math.min(Schedule.TIMEOUT_EVENTS, n + (random.nextBoolean() ? 1 : -1)));
            });
        if (s.replyFateWeights != null)
            extra.add(() -> genes.rfate = (genes.rfate != null ? genes.rfate : s.drawnReplyFate(key)) == Schedule.Fate.DROP ? Schedule.Fate.DELIVER : Schedule.Fate.DROP);
        if (s.late == Schedule.Late.SEQUENCE)
            extra.add(() -> genes.seq = mutateSequence(genes.seq != null ? genes.seq : s.drawnSequence(key, kind), random));
        int field = random.nextInt(6 + extra.size());
        if (field >= 6) { extra.get(field - 6).run(); return; }
        switch (field)
        {
            case 0:
            {
                if (genes.cut == Levels.Level.RANDOM) { genes.fraction = random.nextFloat(); break; }
                List<Levels.Level> ladder = new ArrayList<>(java.util.Arrays.asList(Levels.Level.ONE, Levels.Level.QUORUM_1, Levels.Level.QUORUM, Levels.Level.FAST, Levels.Level.ALL));
                if (kindOfKey(key) != Levels.RoundKind.PRE_ACCEPT) ladder.remove(Levels.Level.FAST);
                else if (s.preAcceptCutWeights != null) ladder.add(0, Levels.Level.NONE);
                int at = Math.max(0, ladder.indexOf(genes.cut)) + (random.nextBoolean() ? 1 : -1);
                genes.cut = ladder.get(Math.max(0, Math.min(ladder.size() - 1, at)));
                break;
            }
            case 1: genes.cutSeed = random.nextLong(); break;
            case 2: genes.fate = Schedule.Fate.values()[random.nextInt(Schedule.Fate.values().length)]; break;
            case 3: genes.ordSeed = random.nextLong(); break;
            case 4:
                if (s.late == Schedule.Late.SEQUENCE || random.nextBoolean()) genes.modeSeed = random.nextLong(); // (under SEQUENCE the mode is NONE: the seed ranks its segments' deliveries)
                else genes.mode = Schedule.Mode.values()[random.nextInt(Schedule.Mode.values().length)];
                break;
            default:
                genes.reply = step(genes.reply, Levels.REPLY, random);
                if (genes.reply == Levels.Level.FAST && kindOfKey(key) != Levels.RoundKind.PRE_ACCEPT) genes.reply = Levels.Level.QUORUM;
        }
    }

    /**
     * (FaultFunnels' round search) a fresh draw of a round's genes from the schedule's distribution, as if under another
     * levels seed: the round's genes and its keyed extras (slow, timeout, reply fate, sequence, where enabled), all
     * shards taking the round's own
     */
    public static void redrawRound(Schedule s, String key, RandomSource random)
    {
        Levels.RoundKind kind = kindOfKey(key);
        long seed = s.levelsSeed;
        s.levelsSeed = random.nextLong() | 1;
        try
        {
            Schedule.RoundGenes genes = s.drawnRoundGenes(key, kind);
            if (s.slowLevelWeights != null) genes.slow = s.drawnSlow(key, kind);
            if (s.timeoutDelayWeights != null) genes.timeoutEvents = s.drawnTimeout(key);
            if (s.replyFateWeights != null) genes.rfate = s.drawnReplyFate(key);
            if (s.late == Schedule.Late.SEQUENCE) genes.seq = s.drawnSequence(key, kind);
            s.roundGenes.put(key, genes);
        }
        finally
        {
            s.levelsSeed = seed;
        }
    }

    private static boolean levelsAnchor(Schedule s, RandomSource random)
    {
        List<FlowGenes> anchored = new ArrayList<>();
        for (FlowGenes f : s.flows) if (f.type != Schedule.FlowType.COORD || f.op > 0) anchored.add(f);
        if (anchored.isEmpty()) return false;
        FlowGenes flow = anchored.get(random.nextInt(anchored.size()));
        RoundEngine.Anchor a = RoundEngine.anchor(s, flow);
        RoundEngine.Anchor b;
        Levels.RoundKind[] kinds = { Levels.RoundKind.PRE_ACCEPT, Levels.RoundKind.ACCEPT, Levels.RoundKind.COMMIT, Levels.RoundKind.APPLY };
        switch (random.nextInt(4))
        {
            case 0: b = a.with(a.kind, a.side == 's' ? 'd' : a.side, step(a.level, Levels.REACH, random), a.all, a.shard); break;
            case 1: b = a.with(a.kind == null ? Levels.RoundKind.APPLY : kinds[Math.max(0, Math.min(3, a.kind.ordinal() + (random.nextBoolean() ? 1 : -1)))], a.kind == null ? 'd' : a.side, a.level, a.all, a.shard); break;
            case 2: b = a.with(a.kind == null ? Levels.RoundKind.PRE_ACCEPT : a.kind, new char[] { 's', 'd', 'r' }[random.nextInt(3)], a.level == Levels.Level.NONE ? Levels.Level.ONE : a.level, a.all, a.shard); break;
            default: b = a.with(a.kind, a.side, a.level, !a.all, -1);
        }
        s.anchorGenes.put(flow.label(), b.spec());
        return true;
    }

    private static boolean levelsSuspect(Schedule s, RandomSource random)
    {
        if (s.suspectChance <= 0) return false;
        List<FlowGenes> recoveries = new ArrayList<>();
        for (FlowGenes f : s.flows) if (f.type == Schedule.FlowType.REC) recoveries.add(f);
        if (recoveries.isEmpty()) return false;
        FlowGenes flow = recoveries.get(random.nextInt(recoveries.size()));
        int choice = random.nextInt(2 + Levels.INFERENCE.size());
        s.suspectGenes.put(flow.label(), choice == 0 ? "off" : choice == 1 ? "on" : Levels.INFERENCE.at(choice - 2).toString());
        return true;
    }

    private static boolean levelsCrash(Schedule s, RandomSource random)
    {
        if (s.crashReplyWeights == null) return false;
        List<FlowGenes> crashing = new ArrayList<>();
        for (FlowGenes f : s.flows) if (f.crashAfter >= 0) crashing.add(f);
        if (crashing.isEmpty()) return false;
        FlowGenes flow = crashing.get(random.nextInt(crashing.size()));
        String explicit = s.crashReplyGenes.get(flow.label());
        Levels.Level[] levels = Levels.REPLY.values();
        Levels.Level level = explicit == null ? levels[random.nextInt(levels.length)] : step(Levels.REPLY.parse(explicit), Levels.REPLY, random);
        s.crashReplyGenes.put(flow.label(), level.name());
        return true;
    }

    private static boolean levelsLevel(Schedule s, RandomSource random)
    {
        String keyS = randomSlotKey(s, random), keyP = randomSlotKey(s, random);
        for (int attempt = 0 ; attempt < 8 && keyS != null && keyS.equals(keyP) ; ++attempt) keyP = randomSlotKey(s, random);
        if (keyS == null || keyS.equals(keyP)) return false;
        Schedule.RoundGenes genes = materialise(s, keyS);
        if (genes.cu == null) genes.cu = new java.util.TreeMap<>();
        String[] scopes = { "out", "in", "rep" };
        String scope = scopes[random.nextInt(3)];
        String level;
        switch (scope)
        {
            case "out": level = Levels.REACH.at(random.nextInt(Levels.REACH.size())).toString(); break;
            case "in": level = Levels.INSIDE.at(random.nextInt(Levels.INSIDE.size())).toString(); break;
            default: level = Levels.REPLY.at(random.nextInt(Levels.REPLY.size())).toString();
        }
        genes.cu.put(keyP + '|' + scope + '|' + (random.decide(0.8f) ? 0 : 1), level);
        if (genes.mode == Schedule.Mode.NONE) genes.mode = Schedule.Mode.BOTH; // (so that the override is read)
        return true;
    }











    private static List<FlowGenes> flowsOfType(Schedule s, FlowType type)
    {
        List<FlowGenes> flows = new ArrayList<>();
        for (FlowGenes flow : s.flows)
            if (flow.type == type) flows.add(flow);
        return flows;
    }

    private static List<FlowGenes> flowsOf(Schedule s, int op, FlowType type)
    {
        List<FlowGenes> flows = new ArrayList<>();
        for (FlowGenes flow : s.flows)
            if (flow.op == op && flow.type == type) flows.add(flow);
        flows.sort(Comparator.comparingInt(f -> f.index));
        return flows;
    }

    private static FlowGenes flowOf(Schedule s, int op, FlowType type, int index)
    {
        for (FlowGenes flow : s.flows)
            if (flow.op == op && flow.type == type && (type == FlowType.COORD || flow.index == index)) return flow;
        return null;
    }

    /** insert the flow after the transaction's other flows (before its first flow of type {@code before}, if any) */
    private static void insertAfterOp(Schedule s, int op, FlowGenes flow, FlowType before)
    {
        int at = -1;
        for (int i = 0 ; i < s.flows.size() ; ++i)
        {
            FlowGenes f = s.flows.get(i);
            if (f.op != op) continue;
            if (before != null && f.type == before) { at = i; break; }
            at = i + 1;
        }
        if (at < 0) s.flows.add(flow);
        else s.flows.add(at, flow);
    }

    /**
     * Adapt a schedule to a different number of transactions: drop the flows of transactions beyond it, and the genes
     * concerning them; and draw flows (as the generator does) for transactions with none
     */
    public static Schedule resize(Schedule s, int txnCount, RandomSource random, Options options)
    {
        s.flows.removeIf(flow -> flow.op >= txnCount);
        if (s.txnConfig != null)
        {
            while (s.txnConfig.size() > txnCount) s.txnConfig.remove(s.txnConfig.size() - 1);
            while (s.txnConfig.size() < txnCount) s.txnConfig.add(ScheduleConfig.drawTxn(random, options));
        }
        s.faults.removeIf(fault -> fault.target != Roles.Role.ANY && fault.target != Roles.Role.NODE && fault.index >= txnCount);
        for (int op = 0 ; op < txnCount ; ++op)
        {
            if (flowOf(s, op, FlowType.COORD, 0) == null)
            {
                // (a transaction's other flows exist without its coordinator's only in a malformed schedule)
                int o = op;
                s.flows.removeIf(flow -> flow.op == o);
                List<FlowGenes> added = options.crashModel == Schedule.CrashModel.RUN ? Schedule.transaction(random, Schedule.runCrashOptions(random, options), op, Schedule.runCrashDecay(random, options))
                                                                                      : Schedule.transaction(random, options, op);
                for (FlowGenes flow : added)
                    if (flow.type == FlowType.REC) Schedule.drawStartGenes(random, options, flow, txnCount);
                s.flows.addAll(added);
            }
        }
        return s;
    }

    /**
     * A child of two schedules for the same configuration (as many transactions), by one of:
     *  - transactions: each transaction's flows from one parent or the other;
     *  - flows: each transaction's coordinator, recoveries and Waiting fetches (as groups) from one parent or the other
     * Node faults come from either parent.
     */
    public static Schedule crossover(Schedule a, Schedule b, RandomSource random, int txnCount, Options options)
    {
        Schedule child = a.copy(), other = b.copy();
        resize(other, txnCount, random, options);
        int mode = random.nextInt(2);
        switch (mode)
        {
            default: throw new AssertionError();
            case 0:
            {
                for (int op = 0 ; op < txnCount ; ++op)
                {
                    if (!random.nextBoolean()) continue;
                    int o = op;
                    child.flows.removeIf(flow -> flow.op == o);
                    for (FlowGenes flow : other.flows)
                        if (flow.op == op) child.flows.add(flow);
                }
                break;
            }
            case 1:
            {
                for (int op = 0 ; op < txnCount ; ++op)
                {
                    for (FlowType type : FlowType.values())
                    {
                        if (!random.nextBoolean()) continue;
                        int o = op;
                        child.flows.removeIf(flow -> flow.op == o && flow.type == type);
                        for (FlowGenes flow : other.flows)
                            if (flow.op == op && flow.type == type) child.flows.add(flow);
                    }
                }
                break;
            }
        }
        if (random.nextBoolean())
        {
            child.faults.clear();
            child.faults.addAll(other.faults);
        }
        // group each transaction's flows as the generator does (coordinator, recoveries by index, Waiting fetches)
        Map<Integer, List<FlowGenes>> byOp = new LinkedHashMap<>();
        for (FlowGenes flow : child.flows)
            byOp.computeIfAbsent(flow.op, ignore -> new ArrayList<>()).add(flow);
        child.flows.clear();
        for (int op = 0 ; op < txnCount ; ++op)
        {
            List<FlowGenes> flows = byOp.getOrDefault(op, List.of());
            List<FlowGenes> sorted = new ArrayList<>(flows);
            sorted.sort(Comparator.comparingInt((FlowGenes f) -> f.type.ordinal()).thenComparingInt(f -> f.index));
            child.flows.addAll(sorted);
        }
        resize(child, txnCount, random, options);
        return child;
    }
}
