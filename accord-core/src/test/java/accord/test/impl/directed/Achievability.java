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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import accord.burn.BurnTestBase;
import accord.test.impl.directed.schedule.Families;
import accord.test.impl.directed.schedule.Families.Mechanic;
import accord.test.impl.directed.schedule.Relaxation;
import accord.test.impl.directed.schedule.Schedule;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * Achievability of a fault from its minimal schedule (plans/tracks/U-achievability.md): a measurement tool, which
 * changes nothing in generated runs.
 * <ul>
 *   <li>replays a schedule file (a levels schedule; positions texts were retired with the positions model) over director seeds, under the
 *       stage-2 mechanics it was extracted with, under each of today's mechanics alone ({@link Mechanic}), and under
 *       all of them; detections are checked to pass under {@code control};</li>
 *   <li>under the chosen mechanics, redraws each gene family as today's generator would (the interleaving model's
 *       cuts, order seeds, modes, replies, anchors, suspect features, all of them, and recovery entry points), and
 *       reports the fraction still detecting, relative to the baseline;</li>
 *   <li>optionally, units redrawn alone (recovery start nodes) that keep fewer than half the
 *       detections.</li>
 * </ul>
 *
 * Usage: Achievability -schedules file,... [-seeds N] [-samples N] [-units N] [-mechanics order,direct,crash_ends,gate,unplanned|all|none]
 *                      [-via prepare|recover|invalidate|maybe] [-replay true] [-families regex] [-legacy true]
 */
public final class Achievability
{
    static
    {
        BurnTestBase.configure();
    }

    private Achievability() {}

    static final class Loaded
    {
        final String config, args;
        final Genome genome;
        final Schedule schedule;
        final Schedule.Options options;

        Loaded(String config, String args, Genome genome, Schedule schedule, Schedule.Options options)
        {
            this.config = config;
            this.args = args;
            this.genome = genome;
            this.schedule = schedule;
            this.options = options;
        }
    }

    static Loaded load(File file, boolean legacy)
    {
        String text;
        try { text = new String(Files.readAllBytes(file.toPath())); }
        catch (IOException e) { throw new UncheckedIOException(e); }
        Matcher m = Pattern.compile("^# DirectedBurn -config (\\S+) (.*) -genome (\\S+) -schedule-file", Pattern.MULTILINE).matcher(text);
        if (!m.find()) throw new IllegalArgumentException("No command line in " + file);
        String args = legacy ? ScenarioOptions.reproducerArgs(m.group(2)) : m.group(2);
        ScenarioOptions options = ScenarioOptions.fromArgs(args);
        Genome genome = Genome.parse(m.group(3), options);
        // (the generator's options at today's defaults, whatever the file's command line: they are what relaxations redraw with)
        Schedule.Options generator = ScenarioOptions.fromArgs("-director schedule").scheduleOptions();
        return new Loaded(m.group(1), args, genome, Schedule.parse(text), generator);
    }

    static boolean detects(Loaded l, Schedule schedule, long seed)
    {
        DirectedBurn.Result run = new DirectedBurn.Result();
        run.hashDecisions = false;
        run.schedule = schedule;
        run.scheduleDirectorSeed = seed;
        String kind = FaultBench.outcome(l.genome, run);
        return !kind.equals("passed") && !kind.equals("limit");
    }

    /** @return {detections, of which control fails} over director seeds 0..seeds-1 */
    static int[] replay(Loaded l, Schedule schedule, Set<Mechanic> mechanics, int seeds)
    {
        int detected = 0, controlFails = 0;
        for (int i = 0 ; i < seeds ; ++i)
        {
            Schedule s = Families.withMechanics(schedule, mechanics, i);
            if (!detects(l, s, i)) continue;
            FaultBench.config("control").apply();
            boolean control = detects(l, s, i);
            FaultBench.config(l.config).apply();
            if (control) ++controlFails;
            else ++detected;
        }
        return new int[] { detected, controlFails };
    }

    static String name(Set<Mechanic> mechanics)
    {
        if (mechanics.isEmpty()) return "stage2";
        if (mechanics.equals(Families.ALL)) return "today";
        StringBuilder sb = new StringBuilder();
        for (Mechanic m : mechanics) sb.append(sb.length() == 0 ? "" : "+").append(m.name().toLowerCase());
        return sb.toString();
    }

    static Map<String, BiFunction<Schedule, RandomSource, Schedule>> families(Loaded l)
    {
        Map<String, BiFunction<Schedule, RandomSource, Schedule>> families = new LinkedHashMap<>();
        for (String aspect : new String[] { "cuts", "order", "modes", "replies", "anchors", "suspect", "all" })
            families.put("levels-" + aspect, (s, r) -> Relaxation.levels(s, r, aspect));
        families.put("via", (s, r) -> Families.viaAsGenerator(s, r, l.options));
        return families;
    }

    /**
     * Adapt the schedule to today's mechanics: search the start nodes of its recoveries jointly (each over the cluster's
     * nodes; greedily, one recovery at a time, if there are more than three), for each entry point, keeping the
     * combination that detects most often over {@code seeds} director seeds
     * @return the best schedule found (under the mechanics), and prints its rate
     */
    static boolean adaptAll = false;
    static Pattern unitKinds = Pattern.compile(".*");
    static String adaptVias = "prepare,recover";

    static Schedule adapt(Loaded l, Schedule base, Set<Mechanic> mechanics, int seeds, StringBuilder report)
    {
        java.util.TreeSet<Integer> nodes = new java.util.TreeSet<>();
        for (Schedule.FlowGenes flow : base.flows)
        {
            if (flow.node >= 0) nodes.add(flow.node);
        }
        List<Integer> recs = new ArrayList<>();
        // (the recoveries without an explicit start node, whose node the progress log chose; all of them with -adapt-all)
        for (int f = 0 ; f < base.flows.size() ; ++f)
            if (base.flows.get(f).type == Schedule.FlowType.REC && (adaptAll || base.flows.get(f).node < 0)) recs.add(f);
        List<Integer> nodeList = new ArrayList<>(nodes);
        Schedule best = base;
        int bestCount = -1;
        for (String viaName : adaptVias.split(","))
        {
            Schedule start = Families.via(base, entryOf(viaName));
            Schedule viaBest = start;
            int viaBestCount = count(l, start, mechanics, seeds), good = 0, tried = 0;
            if (recs.size() <= 3)
            {
                int combos = 1;
                for (int i = 0 ; i < recs.size() ; ++i) combos *= nodeList.size();
                for (int c = 0 ; c < combos ; ++c)
                {
                    Schedule candidate = start.copy();
                    int code = c;
                    for (int f : recs) { candidate.flows.get(f).node = nodeList.get(code % nodeList.size()); code /= nodeList.size(); }
                    int n = count(l, candidate, mechanics, seeds);
                    ++tried;
                    if (2 * n >= seeds && n > 0) ++good;
                    if (n > viaBestCount) { viaBestCount = n; viaBest = candidate; }
                }
            }
            else
            {
                for (int f : recs)
                {
                    Schedule round = viaBest;
                    for (int node : nodeList)
                    {
                        Schedule candidate = round.copy();
                        candidate.flows.get(f).node = node;
                        int n = count(l, candidate, mechanics, seeds);
                        if (n > viaBestCount) { viaBestCount = n; viaBest = candidate; }
                    }
                }
            }
            StringBuilder starts = new StringBuilder();
            for (int f : recs) starts.append(starts.length() == 0 ? "" : ",").append(viaBest.flows.get(f).label()).append('@').append(viaBest.flows.get(f).node);
            report.append(String.format(" via-%s=%d/%d(%s; %d/%d start combinations detect at least half as often)", viaName, viaBestCount, seeds, starts, good, tried));
            if (viaBestCount > bestCount) { bestCount = viaBestCount; best = viaBest; }
        }
        return best;
    }

    /** the roles of a recovery's explicit start node in a run of the schedule: coordinators, and replicas of each transaction */
    static String role(Loaded l, Schedule schedule, Set<Mechanic> mechanics, int flowIndex)
    {
        DirectedBurn.Result probe = new DirectedBurn.Result();
        probe.hashDecisions = false;
        probe.schedule = Families.withMechanics(schedule, mechanics, 0);
        probe.scheduleDirectorSeed = 0L;
        FaultBench.outcome(l.genome, probe);
        accord.test.impl.directed.schedule.ScheduleContext context = probe.director.context();
        Schedule.FlowGenes flow = schedule.flows.get(flowIndex);
        accord.local.Node.Id node = new accord.local.Node.Id(flow.node);
        StringBuilder sb = new StringBuilder();
        for (int op = 0 ; op < context.txnCount() ; ++op)
        {
            if (node.equals(context.coordinator(op))) sb.append(op == flow.op ? "own" : "other").append(" coordinator (T").append(op).append(") ");
            boolean replica = false;
            for (accord.topology.Shard shard : context.shards(op)) replica |= shard.nodes.contains(node);
            sb.append(replica ? "" : "not ").append("replica of T").append(op).append(' ');
        }
        return sb.toString().trim();
    }

    /** @return the replicas of the transaction's shards (as the director's start-node choice sees them) */
    static List<Integer> replicas(Loaded l, Schedule schedule, Set<Mechanic> mechanics, int op)
    {
        DirectedBurn.Result probe = new DirectedBurn.Result();
        probe.hashDecisions = false;
        probe.schedule = Families.withMechanics(schedule, mechanics, 0);
        probe.scheduleDirectorSeed = 0L;
        FaultBench.outcome(l.genome, probe);
        java.util.TreeSet<Integer> ids = new java.util.TreeSet<>();
        for (accord.topology.Shard shard : probe.director.context().shards(op))
            for (accord.local.Node.Id id : shard.nodes) ids.add(id.id);
        return new ArrayList<>(ids);
    }

    /** the recovery started at another node */
    static Schedule swapStart(Schedule schedule, int flowIndex, int node)
    {
        Schedule s = schedule.copy();
        Schedule.FlowGenes flow = s.flows.get(flowIndex);
        flow.node = node;
        return s;
    }

    static int count(Loaded l, Schedule schedule, Set<Mechanic> mechanics, int seeds)
    {
        int n = 0;
        for (int i = 0 ; i < seeds ; ++i)
            if (detects(l, Families.withMechanics(schedule, mechanics, i), i)) ++n;
        return n;
    }

    public static void main(String[] args)
    {
        List<File> files = new ArrayList<>();
        int seeds = 200, samples = 200, units = 0;
        Set<Mechanic> mechanics = EnumSet.allOf(Mechanic.class);
        String via = null, only = null;
        boolean replay = true, legacy = false;
        int adaptSeeds = 0;
        File out = null, keep = null;
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                default: throw new IllegalArgumentException("Invalid option " + args[i]);
                case "-schedules": for (String f : args[i + 1].split(",")) files.add(new File(f)); break;
                case "-seeds": seeds = Integer.parseInt(args[i + 1]); break;
                case "-samples": samples = Integer.parseInt(args[i + 1]); break;
                case "-unit-kinds": unitKinds = Pattern.compile(args[i + 1]); break;
                case "-units": units = Integer.parseInt(args[i + 1]); break;
                case "-via": via = args[i + 1]; break;
                case "-replay": replay = Boolean.parseBoolean(args[i + 1]); break;
                case "-families": only = args[i + 1]; break;
                case "-legacy": legacy = Boolean.parseBoolean(args[i + 1]); break;
                case "-adapt-all": adaptAll = Boolean.parseBoolean(args[i + 1]); break;
                case "-adapt-via": adaptVias = args[i + 1]; break;
                case "-adapt": adaptSeeds = Integer.parseInt(args[i + 1]); break;
                case "-out": out = new File(args[i + 1]); break;
                case "-keep": keep = new File(args[i + 1]); break;
                case "-mechanics":
                    mechanics = EnumSet.noneOf(Mechanic.class);
                    if (args[i + 1].equals("all")) mechanics = EnumSet.allOf(Mechanic.class);
                    else if (!args[i + 1].equals("none"))
                        for (String m : args[i + 1].split(",")) mechanics.add(Mechanic.valueOf(m.toUpperCase()));
                    break;
            }
        }
        for (File file : files)
        {
            Loaded l = load(file, legacy);
            FaultBench.config(l.config).apply();
            String label = String.format("%-30s", l.config);
            Schedule base = l.schedule;
            // (unplanned genes are drawn per run, as the generator does, rather than fixed by an adapted schedule's seed)
            if (mechanics.contains(Mechanic.UNPLANNED)) base.unplannedSeed = 0;
            if (via != null)
                base = Families.via(base, entryOf(via));
            if (replay)
            {
                List<Set<Mechanic>> sets = new ArrayList<>();
                sets.add(EnumSet.noneOf(Mechanic.class));
                for (Mechanic m : Mechanic.values()) sets.add(EnumSet.of(m));
                sets.add(EnumSet.allOf(Mechanic.class));
                StringBuilder sb = new StringBuilder("REPLAY " + label);
                for (Set<Mechanic> set : sets)
                {
                    int[] r = replay(l, base, set, seeds);
                    sb.append(String.format(" %s=%d/%d%s", name(set), r[0], seeds, r[1] > 0 ? "(!" + r[1] + ")" : ""));
                }
                if (base.flows.stream().anyMatch(f -> f.type == Schedule.FlowType.REC))
                {
                    for (String v : new String[] { "recover", "invalidate", "maybe" })
                    {
                        Schedule s = Families.via(base, entryOf(v));
                        int[] r = replay(l, s, EnumSet.allOf(Mechanic.class), seeds);
                        sb.append(String.format(" today-via-%s=%d/%d%s", v, r[0], seeds, r[1] > 0 ? "(!" + r[1] + ")" : ""));
                    }
                }
                System.out.println(sb);
            }
            if (adaptSeeds > 0)
            {
                StringBuilder sb = new StringBuilder("ADAPT " + label + " [" + name(mechanics) + ']');
                Schedule adapted = adapt(l, base, mechanics, adaptSeeds, sb);
                System.out.println(sb);
                if (out != null)
                {
                    out.mkdirs();
                    String header;
                    try { header = Files.readAllLines(file.toPath()).get(0); }
                    catch (IOException e) { throw new UncheckedIOException(e); }
                    try { Files.write(new File(out, l.config + ".today.schedule").toPath(), (header + "\n# adapted to today's mechanics by Achievability -adapt (" + sb.substring(sb.indexOf("]") + 1).trim() + ")\n" + Families.withMechanics(adapted, mechanics, 0).toText()).getBytes()); }
                    catch (IOException e) { throw new UncheckedIOException(e); }
                }
                // (relaxations then start from the adapted schedule)
                base = adapted;
            }
            if (samples <= 0)
                continue;
            int baselineCount = 0;
            for (int i = 0 ; i < samples ; ++i)
                if (detects(l, Families.withMechanics(base, mechanics, i), i)) ++baselineCount;
            double baseline = Math.max(1, baselineCount) / (double) samples;
            StringBuilder sb = new StringBuilder(String.format("FAMILY %s [%s] baseline=%d/%d", label, name(mechanics), baselineCount, samples));
            for (Map.Entry<String, BiFunction<Schedule, RandomSource, Schedule>> e : families(l).entrySet())
            {
                if (only != null && !e.getKey().matches(only)) continue;
                RandomSource random = new DefaultRandom(e.getKey().hashCode());
                int detected = 0;
                boolean kept = false;
                for (int i = 0 ; i < samples ; ++i)
                {
                    Schedule relaxed = Families.withMechanics(e.getValue().apply(base, random), mechanics, i);
                    if (!detects(l, relaxed, i)) continue;
                    ++detected;
                    if (keep != null && !kept)
                    {
                        // (the first detecting sample, with the director seed it detected with)
                        kept = true;
                        keep.mkdirs();
                        try { Files.write(new File(keep, l.config + '.' + e.getKey() + ".schedule").toPath(), (Files.readAllLines(file.toPath()).get(0) + "\n# " + e.getKey() + " sample " + i + ", detecting with director seed " + i + "\n" + relaxed.toText()).getBytes()); }
                        catch (IOException ex) { throw new UncheckedIOException(ex); }
                    }
                }
                sb.append(String.format(" %s=%d(%.3f)", e.getKey(), detected, detected / (double) samples / baseline));
            }
            System.out.println(sb);
            if (units > 0 && baselineCount > 0)
            {
                // (units redrawn alone: each recovery's start node (withheld replies were of retired waves); the product over a
                // family's units estimates its factor when it is below resolution, assuming the units independent given
                // the rest)
                Map<String, Double> products = new LinkedHashMap<>();
                List<String> binding = new ArrayList<>();
                for (int f = 0 ; f < base.flows.size() ; ++f)
                {
                    Schedule.FlowGenes flow = base.flows.get(f);
                    if (flow.type == Schedule.FlowType.REC && flow.node >= 0 && unitKinds.matcher("start").matches())
                    {
                        Schedule s = base.copy();
                        s.flows.get(f).node = -1;
                        int detected = 0;
                        for (int i = 0 ; i < units ; ++i)
                            if (detects(l, Families.withMechanics(s, mechanics, i), i)) ++detected;
                        double fraction = Math.min(1, detected / (double) units / baseline);
                        products.merge("start-nodes", Math.max(fraction, 0.5 / units), (a, b) -> a * b);
                        if (fraction < 0.5) binding.add(String.format("start-node %s %.2f (n%d: %s)", flow.label(), fraction, flow.node, role(l, base, mechanics, f)));
                        // as the director draws it (a replica, uniformly)
                        List<Integer> replicas = replicas(l, base, mechanics, flow.op);
                        int swapDetected = 0, swapRuns = 0;
                        StringBuilder good = new StringBuilder();
                        for (int node : replicas)
                        {
                            Schedule swapped = swapStart(base, f, node);
                            int d = 0;
                            for (int i = 0 ; i < Math.max(1, units / replicas.size()) ; ++i, ++swapRuns)
                                if (detects(l, Families.withMechanics(swapped, mechanics, i), i)) { ++d; ++swapDetected; }
                            if (d > 0) good.append(' ').append(node).append('(').append(d).append(')');
                        }
                        double swapFraction = Math.min(1, swapDetected / (double) Math.max(1, swapRuns) / baseline);
                        products.merge("start-swapped", Math.max(swapFraction, 0.5 / Math.max(1, swapRuns)), (a, b) -> a * b);
                        if (swapFraction < 0.5) binding.add(String.format("start-swapped %s %.2f (replicas %s; detecting at%s)", flow.label(), swapFraction, replicas, good));
                    }
                }
                StringBuilder ub = new StringBuilder(String.format("UNITS %s [%s]", label, name(mechanics)));
                products.forEach((k, v) -> ub.append(String.format(" %s=%.1e", k, v)));
                ub.append(String.format(" (%d binding units)", binding.size()));
                System.out.println(ub);
                for (String b : binding) System.out.println("UNIT " + l.config + ' ' + b);
            }
        }
        System.exit(0);
    }

    /** the entry point named by {@code -via}'s values (recover, prepare, invalidate, maybe) */
    static Schedule.Entry entryOf(String name)
    {
        return name.equals("maybe") ? Schedule.Entry.MAYBE_RECOVER : Schedule.Entry.valueOf(name.toUpperCase());
    }
}
