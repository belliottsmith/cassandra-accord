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

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.burn.BurnTestBase;
import accord.burn.BurnTestBase.Workload;
import accord.burn.SimulationException;
import accord.impl.TopologyFactory;
import accord.impl.basic.Cluster;
import accord.impl.basic.InMemoryJournal;
import accord.impl.basic.RandomDelayQueue;
import accord.local.Node.Id;
import accord.test.impl.directed.schedule.Rounds;
import accord.test.impl.directed.schedule.Schedule;
import accord.test.impl.directed.schedule.ScheduleDirector;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.topology.TopologyRandomizer;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.burn.BurnTestBase.HASH_RANGE_END;
import static accord.burn.BurnTestBase.HASH_RANGE_START;
import static accord.burn.BurnTestBase.burn;
import static accord.burn.BurnTestBase.generateIds;
import static accord.burn.BurnTestBase.randomTxnIdGenerator;
import static accord.impl.PrefixedIntHashKey.ranges;
import static accord.utils.Invariants.illegalArgument;

/**
 * A burn test in which each transaction follows a deliberate {@link Plan}, driven by a {@link DirectedSimulation}
 * rather than by randomised network delays and timeouts. See {@link Scenario}. Run from JUnit by
 * {@link accord.burn.DirectedBurnTest}, or from the command line by this class's {@link #main} (the reproducers
 * printed by {@link FaultBench} and {@link #commandLine} are arguments to it).
 *
 * Usage: DirectedBurn [-s seed,...|-genome lineage|-c count|-loop-seed seed] [-flips call:seed,...]
 *                     [-explore replays [-flips-per-run N]] [-config name] [-schedule-file file]
 *                     [scenario options, see {@link ScenarioOptions}]
 * With {@code -director schedule}, {@code -schedule-file} enacts the schedule in the file (see {@link Schedule#parse})
 * in the genomes' runs instead of their own.
 */
public class DirectedBurn
{
    private static final Logger logger = LoggerFactory.getLogger(DirectedBurn.class);

    static
    {
        // apply the burn test's configuration of ProtocolModifiers before anything uses it, and FaultBench's (so that tests
        // using both, in one JVM, do not depend on which class is initialised first)
        BurnTestBase.configure();
        FaultBench.init();
    }

    /** Initialises this class: the burn test's and FaultBench's ProtocolModifiers configuration, before any use of it */
    public static void configure() {}

    /** the maximum number of decisions (or clock advances) in a run */
    static final int MAX_STEPS = 200_000;

    /** if set, append each run's timeline ({@link Rounds#dump}) to this file */
    private static final String DUMP_TIMELINE = System.getProperty("accord.directed.timeline");
    /** record every run's timeline (e.g. to check that recording does not affect behaviour) */
    private static final boolean RECORD_PARTS = DUMP_TIMELINE != null || Boolean.getBoolean("accord.directed.recordParts");

    public static class Result
    {
        /** the calls made to the director: those before startCalls were made during startup */
        long startCalls, calls;
        /** the features of the run's outcome, and the decision at which each was first observed (see {@link RunOutcome#features}) */
        Map<String, Long> features = Map.of();
        /** each activated fault, and the decision at which it was first activated (see {@link RunFeatures#activatedAt}) */
        Map<String, Long> activatedAt = Map.of();
        /** if {@link #trackStates}, the abstract state at each decision */
        List<AbstractStates.Step> stepStates = List.of();
        /** the CPU time taken by the run */
        long cpuNanos;
        /** the number of decisions taken, and a hash of their descriptions (see {@link Scenario#report}) */
        int decisions, decisionHash;
        /** hashes of only the actions of the decisions taken, and of only their reasons (see {@link DirectedSimulation.Decision#action}) */
        int actionHash, reasonHash;
        /** the number of decisions taken by category of reason (e.g. "deliver") */
        Map<String, Integer> reasons = Map.of();
        /** the abstract outcome of the run (see {@link RunOutcome#signature}), if it could be computed */
        @Nullable String signature;
        final OracleStats stats = new OracleStats();
        /** whether to record the abstract protocol state at each decision (see {@link AbstractStates}, {@link GraphSearch}) */
        final boolean trackStates;
        /**
         * whether to hash the descriptions of the run's decisions (for {@link Fingerprint} and reproducibility
         * checks); formatting them costs a substantial fraction of a run, so searches that do not need them omit it
         */
        boolean hashDecisions = true;
        /** whether to record the run's timeline ({@link #parts}) */
        boolean recordParts = RECORD_PARTS;
        /** if {@link #recordParts} (or the run is scheduled), the run's flows, rounds and classified decisions */
        @Nullable Rounds parts;
        /** if the run is scheduled ({@link ScenarioOptions.DirectorKind#SCHEDULE}), its director */
        @Nullable ScheduleDirector director;
        /** if the run is scheduled, the schedule to enact instead of the genome's (e.g. extracted or hand-written; see {@link Schedule#parse}) */
        @Nullable Schedule schedule;
        /** if non-null, the seed of a scheduled run's director's own choices (e.g. the order of a part's messages), instead of the genome's */
        @Nullable Long scheduleDirectorSeed;
        /** if non-negative, for a scheduled run, the call from which the rest of the run is redrawn with {@link #redrawSeed} (see {@link ScheduleDirector#redrawAt}) */
        long redrawAt = -1;
        long redrawSeed;
        /** whether to record the abstract state of the cluster as it changes (see {@link Cells}, {@link GoExplore}) */
        boolean recordCells;
        /** if {@link #recordCells}, the states recorded */
        @Nullable Cells cells;
        /** with {@code -Daccord.directed.activationState=true}, the state at the run's first fault activation (see {@link ActivationState}) */
        @Nullable Set<String> activationState;
        /**
         * with {@code -Daccord.directed.margins=true} (or {@code activationState}), the margins of all the run's decisions at
         * its end, as features ({@link DecisionMargins#features}, labelled as {@link ActivationState} labels them), and
         * the decisions themselves
         */
        @Nullable Set<String> marginFeatures;
        @Nullable List<DecisionMargins.Decision> decisionMargins;
        /** if non-null, called once the simulation and (if scheduled) its director are set up, e.g. to attach a {@link accord.test.impl.directed.schedule.Tracer}; must not affect the run */
        @Nullable java.util.function.BiConsumer<DirectedSimulation, Result> onAttach = defaultOnAttach;
        /** the default of {@link #onAttach} (e.g. {@code Explain -fingerprint} traces every run) */
        static @Nullable java.util.function.BiConsumer<DirectedSimulation, Result> defaultOnAttach;

        Result()
        {
            this(false);
        }

        Result(boolean trackStates)
        {
            this.trackStates = trackStates;
        }
    }

    /**
     * Run a random genome with the default options
     */
    public static Result run(long seed)
    {
        return run(Genome.random(seed, new ScenarioOptions()));
    }

    static Result run(Genome genome)
    {
        return run(genome, new Result());
    }

    /**
     * @param result populated with the outcome of the run, even if it fails
     */
    static Result run(Genome genome, Result result)
    {
        logger.info("Genome: {}", genome.lineage);
        ScenarioOptions options = genome.options;
        long seed = genome.baseSeed;
        Flips flips = genome.flips();
        RandomSource random = new DefaultRandom(seed);
        long startCpuNanos = CpuTime.nanos();
        try
        {
            List<Id> clients = generateIds(true, 1);
            int[] shape = topologyShape(random, genome, options);
            int rf = shape[0];
            List<Id> nodes = generateIds(false, shape[1]);
            TopologyFactory topologyFactory = new TopologyFactory(rf, ranges(0, HASH_RANGE_START, HASH_RANGE_END, shape[2]));
            TopologyFactory baseTopologyFactory = topologyFactory;
            // the schedule director's configuration genes, if its schedule has them (Track A, R's proposal 8; see ScheduleConfig)
            Schedule configSchedule = options.director == ScenarioOptions.DirectorKind.SCHEDULE ? (result.schedule != null ? result.schedule : genome.schedule()) : null;
            if (configSchedule != null && configSchedule.txnConfig == null)
                configSchedule = null;
            if (options.electorateChance > 0)
            {
                // (forked either way, so that the rest of the run draws as it would)
                RandomSource electorateRandom = random.fork();
                topologyFactory = configSchedule != null ? electoratesOf(topologyFactory, configSchedule) : shrinkElectorates(topologyFactory, electorateRandom, options.electorateChance);
            }
            int operations = genome.plans.size();

            Scenario scenario = new Scenario(new DefaultRandom(genome.directorSeed), genome, result.stats, result.trackStates);
            scenario.hashDecisions = result.hashDecisions;
            accord.test.impl.directed.schedule.ScheduleConfig config = null;
            if (configSchedule != null)
            {
                Topology baseTopology = baseTopologyFactory.toTopology(nodes);
                config = new accord.test.impl.directed.schedule.ScheduleConfig(configSchedule, configSchedule.options(options.scheduleOptions()), keys -> replicasOf(baseTopology, keys));
                scenario.configOverride = config;
            }
            accord.test.impl.directed.schedule.ScheduleConfig attachConfig = config;
            accord.test.impl.directed.schedule.Sources.Holder sorterHolder = new accord.test.impl.directed.schedule.Sources.Holder();
            Workload workload = (rnd, listener, executor, clientIds, nodeIds, keys, ops) ->
                                scenario.requests(listener, TimedDataStore.wrap(genome, executor), clientIds, nodeIds, keys, randomTxnIdGenerator(rnd, genome.options.fullRandomSetup));

            try
            {
                burn(random, topologyFactory, clients, nodes, genome.keyCount, 1, operations, operations,
                     ignore -> RandomDelayQueue.withoutJitter(), InMemoryJournal::new, workload,
                     isComplete -> {
                         accord.test.impl.directed.schedule.TxnIdSkew skew = new accord.test.impl.directed.schedule.TxnIdSkew(scenario.uniqueTimesPolicy());
                         DirectedCluster directedCluster = new DirectedCluster(new BenignDirector(random.fork()), skew, isComplete, MAX_STEPS, simulation -> {
                             scenario.configure(simulation);
                             boolean scheduled = options.director == ScenarioOptions.DirectorKind.SCHEDULE;
                             if (result.recordParts || scheduled)
                                 result.parts = Rounds.attach(simulation, scenario::labelOf, scenario::coordinatorLabelOf);
                             if (scheduled)
                             {
                                 Schedule schedule = result.schedule != null ? result.schedule : genome.schedule();
                                 long directorSeed = result.scheduleDirectorSeed != null ? result.scheduleDirectorSeed : genome.directorSeed;
                                 skew.set(schedule);
                                 result.director = new accord.test.impl.directed.schedule.RoundEngine(schedule, scenario.scheduleContext(), result.parts, new DefaultRandom(directorSeed));
                                 result.director.redraws.putAll(genome.redraws);
                                 if (scenario.conformance != null)
                                     scenario.conformance.txnNote = result.director::coordinatorCrashNote;
                                 if (attachConfig != null)
                                     result.director.attach(attachConfig);
                                 if (schedule.sources == accord.test.impl.directed.schedule.Schedule.SourceChoice.SORTER)
                                     result.director.sources = accord.test.impl.directed.schedule.Sources.attach(simulation, sorterHolder, schedule, scenario.scheduleContext(), result.parts);
                                 if (result.redrawAt >= 0)
                                 {
                                     result.director.redraws.tailMap(result.redrawAt, true).clear();
                                     result.director.redraws.put(result.redrawAt, result.redrawSeed);
                                 }
                                 if (result.recordCells)
                                 {
                                     Cells cells = new Cells(simulation.nodes().values(), scenario.model, scenario.plans);
                                     result.cells = cells;
                                     result.director.onDecide = cells::record;
                                     if (scenario.runFeatures != null) scenario.runFeatures.alsoOnBranch = cells::onBranch;
                                 }
                                 if (scenario.arrivals != null)
                                     result.director.localEvents = scenario.arrivals::onLocalEvent;
                                 simulation.setDirector(result.director);
                             }
                             simulation.setPerturber(flips);
                             if (result.onAttach != null) result.onAttach.accept(simulation, result);
                             result.startCalls = simulation.calls();
                         }, result.stats);
                         // (the nodes' sorters consult the run's sources once the schedule director installs them; until then, and without them, they sort as the implementation's)
                         if (options.director == ScenarioOptions.DirectorKind.SCHEDULE)
                             directedCluster.sorters = sorterHolder;
                         Cluster.Options clusterOptions = Cluster.Options.directed(directedCluster);
                         // bootstrapping after an ownership change requests syncs of the durability service
                         clusterOptions.durabilityOnRequest = genome.epochChange != null;
                         return clusterOptions;
                     });
            }
            finally
            {
                scenario.report();
                if (scenario.simulation != null)
                {
                    result.calls = scenario.simulation.calls();
                    result.decisions = scenario.simulation.decisions().size();
                }
                result.decisionHash = scenario.report.decisionHash;
                result.actionHash = scenario.report.actionHash;
                result.reasonHash = scenario.report.reasonHash;
                result.reasons = scenario.report.reasons;
                result.signature = scenario.report.signature;
                result.features = scenario.report.features;
                if (scenario.runFeatures != null) result.activatedAt = new java.util.HashMap<>(scenario.runFeatures.activatedAt);
                result.activationState = scenario.activationState;
                if (scenario.margins != null)
                {
                    result.decisionMargins = scenario.margins.decisions();
                    result.marginFeatures = ActivationState.margins(scenario.margins, scenario.model, scenario.plans);
                }
                result.stepStates = scenario.stepStates();
                result.cpuNanos = CpuTime.nanos() - startCpuNanos;
                if (DUMP_TIMELINE != null && result.parts != null)
                    dumpTimeline(genome, result.parts);
                if (result.director != null)
                {
                    logger.info("Schedule stats: {}", result.director.stats());
                    if (result.director.schedule.meta != null)
                        logger.info("Schedule {}", result.director.schedule.meta.toText());
                }
            }
            return result;
        }
        catch (Throwable t)
        {
            logger.error("Exception running directed burn test for genome {}:", genome.lineage, t);
            throw SimulationException.wrap(seed, t);
        }
    }

    /**
     * Run random genomes (narrow, with epoch changes, and scheduled) recording their timelines, and check that every
     * decision is attributed to a flow and round (see {@link Rounds}), so that schedules may name every event
     */
    public static void assertTimelinesClassified(long seed)
    {
        RandomSource seeds = new DefaultRandom(seed);
        ScenarioOptions narrow = ScenarioOptions.fromArgs("-keys 1 -ops 1-3 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3");
        ScenarioOptions epochs = ScenarioOptions.fromArgs("-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -epoch-changes 1 -epoch-orders 0.5 -second-epoch 0.5");
        ScenarioOptions scheduled = ScenarioOptions.fromArgs("-keys 1 -ops 1-3 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -director schedule");
        for (ScenarioOptions options : new ScenarioOptions[] { narrow, epochs, scheduled })
        {
            for (int i = 0 ; i < 10 ; ++i)
            {
                Genome genome = Genome.random(seeds.nextLong(), options);
                Result result = new Result();
                result.recordParts = true;
                result.hashDecisions = false;
                run(genome, result);
                for (Rounds.DecisionRecord decision : result.parts.decisions)
                {
                    if (decision.choiceKind != null && (decision.key == null || decision.flow.kind == accord.test.impl.directed.schedule.Flow.Kind.UNKNOWN))
                        throw new AssertionError("Unclassified decision " + decision + " in " + commandLine(null, genome));
                }
            }
        }
    }

    private static void dumpTimeline(Genome genome, Rounds parts)
    {
        try (PrintStream out = new PrintStream(new FileOutputStream(DUMP_TIMELINE, true)))
        {
            out.println("# genome " + genome.lineage);
            parts.dump(out);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * With the given probability per shard, reduce its fast path electorate to a random subset of its replicas
     * (no smaller than the recovery quorum), so that we explore the quorum intersections of smaller electorates
     */
    /** @return the run's {rf, node count, shard count}, drawn from its random as the run does, first */
    static int[] topologyShape(RandomSource random, Genome genome, ScenarioOptions options)
    {
        int rf = options.rfs != null ? options.rfs[random.nextInt(options.rfs.length)] : random.pick(TopologyRandomizer.MIN_RF, 3, 5, 7);
        int nodeCount = random.nextInt(rf, rf + 3);
        // an ownership change needs a node that does not yet replicate the shard (see EpochChanges)
        if (genome.epochChange != null && genome.epochChange.kind == EpochChanges.Kind.OWNERSHIP)
            nodeCount = Math.max(nodeCount, rf + 1);
        int shardCount = random.nextInt(Math.max(nodeCount + 1, rf), nodeCount * 3);
        return new int[] { rf, nodeCount, shardCount };
    }

    /**
     * @return the entries of {@code genes} electorate genes that the genome's run reads for the shards its transactions'
     *         keys touch (shard index modulo genes; see ScheduleConfig.electorate), in order (Track A gen-6 ELECTORATE fix)
     */
    static int[] electorateEntriesRead(Genome genome, int genes)
    {
        int[] shape = topologyShape(new DefaultRandom(genome.baseSeed), genome, genome.options);
        Topology topology = new TopologyFactory(shape[0], ranges(0, HASH_RANGE_START, HASH_RANGE_END, shape[2])).toTopology(generateIds(false, shape[1]));
        Shard[] all = topology.shards().toArray(new Shard[0]);
        java.util.TreeSet<Integer> entries = new TreeSet<>();
        for (Genome.PlanGenes plan : genome.plans)
        {
            for (int k : plan.keys)
            {
                accord.impl.PrefixedIntHashKey.Key key = accord.impl.PrefixedIntHashKey.key(0, k, accord.burn.BurnTestBase.hash(k));
                for (int i = 0 ; i < all.length ; ++i)
                    if (all[i].contains(key.toUnseekable())) entries.add(i % Math.max(1, genes));
            }
        }
        return entries.stream().mapToInt(Integer::intValue).toArray();
    }

    /** the replicas of the keys in the topology */
    static java.util.SortedSet<Id> replicasOf(Topology topology, int[] keys)
    {
        java.util.SortedSet<Id> replicas = new TreeSet<>();
        for (int k : keys)
        {
            accord.impl.PrefixedIntHashKey.Key key = accord.impl.PrefixedIntHashKey.key(0, k, accord.burn.BurnTestBase.hash(k));
            for (Shard shard : topology.shards())
                if (shard.contains(key.toUnseekable())) replicas.addAll(shard.nodes);
        }
        return replicas;
    }

    /** the electorates the schedule's genes give each shard (see ScheduleConfig.electorate), keyed by the shard's index */
    static TopologyFactory electoratesOf(TopologyFactory factory, Schedule schedule)
    {
        return new TopologyFactory(factory.rf, factory.shardRanges)
        {
            @Override
            public Topology toTopology(Id[] cluster)
            {
                Topology topology = super.toTopology(cluster);
                boolean hasPrivileged = BurnTestBase.protocolConfig.hasPrivilegedCoordinator();
                List<Shard> shards = new ArrayList<>();
                Shard[] all = topology.shards().toArray(new Shard[0]);
                for (int i = 0 ; i < all.length ; ++i)
                {
                    Shard shard = all[i];
                    java.util.SortedSet<Id> electorate = accord.test.impl.directed.schedule.ScheduleConfig.electorate(schedule, i, shard, EpochChanges.minElectorateSize(shard, hasPrivileged));
                    shards.add(electorate == null ? shard : Shard.create(shard.range, shard.nodes, electorate));
                }
                return new Topology(topology.epoch(), shards.toArray(new Shard[0]));
            }
        };
    }

    static TopologyFactory shrinkElectorates(TopologyFactory factory, RandomSource random, float chance)
    {
        return new TopologyFactory(factory.rf, factory.shardRanges)
        {
            @Override
            public Topology toTopology(Id[] cluster)
            {
                Topology topology = super.toTopology(cluster);
                boolean hasPrivileged = BurnTestBase.protocolConfig.hasPrivilegedCoordinator();
                List<Shard> shards = new ArrayList<>();
                for (Shard shard : topology.shards())
                {
                    int minSize = EpochChanges.minElectorateSize(shard, hasPrivileged);
                    if (minSize >= shard.nodes.size() || !random.decide(chance)) { shards.add(shard); continue; }
                    int size = random.nextInt(minSize, shard.nodes.size());
                    List<Id> electorate = new ArrayList<>(shard.nodes);
                    while (electorate.size() > size)
                        electorate.remove(random.nextInt(electorate.size()));
                    shards.add(Shard.create(shard.range, shard.nodes, new TreeSet<>(electorate)));
                }
                return new Topology(topology.epoch(), shards.toArray(new Shard[0]));
            }
        };
    }

    /**
     * Run random genomes (with the default and with narrow options) twice each, failing if the runs differ
     * (whether or not they succeed)
     */
    public static void assertReproducible(long seed)
    {
        ScenarioOptions narrow = new ScenarioOptions();
        narrow.keys = 1;
        narrow.minOps = 1;
        narrow.maxOps = 2;
        narrow.voteChance = 0.5f;
        narrow.gateChance = 0.3f;
        narrow.electorateChance = 0.7f;
        for (ScenarioOptions options : new ScenarioOptions[] { new ScenarioOptions(), narrow.resolve() })
        {
            Genome genome = Genome.random(seed, options);
            Result first = runCatching(genome), second = runCatching(genome);
            if (first.decisions != second.decisions || first.decisionHash != second.decisionHash || !first.features.equals(second.features))
                throw new AssertionError(commandLine(null, genome) + " is not reproducible: " + first.decisions + " decisions (hash " + first.decisionHash + ") vs " + second.decisions + " (hash " + second.decisionHash + ')');
        }
    }

    /**
     * Check that a run does not depend on what the JVM ran before it (e.g. a reproducer found by a long-running
     * worker, replayed in a fresh JVM): genomes run first, then after runs of other options and genomes, take the
     * same decisions. The CPU limit is raised, as the first runs of a JVM are several times slower (not yet compiled).
     */
    /**
     * Under the interleaving model: a run's schedule with its keyed draws made explicit
     * ({@code RoundEngine.materialised}) replays the run's decisions exactly
     */
    /**
     * Under the interleaving model, round-key stability in runs (R-interleaving.md 14.2): a genome whose one
     * round line is mutated (LV_ROUND) draws, in its run, the same genes for every other round both runs opened, and
     * the same anchors and suspect features
     */
    public static void assertRoundKeysStable(long seed)
    {
        String narrow = "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 60 -director schedule";
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(seed);
        int compared = 0;
        for (int i = 0 ; i < 6 ; ++i)
        {
            ScenarioOptions options = ScenarioOptions.fromArgs(i % 2 == 0 ? narrow : narrow.replace("-keys 1", "-keys 2"));
            Genome genome = Genome.random(seed + i, options);
            Result a = runCatching(genome);
            accord.test.impl.directed.schedule.Schedule ma = ((accord.test.impl.directed.schedule.RoundEngine) a.director).materialised();
            Genome mutated = genome.copy("k");
            accord.test.impl.directed.schedule.Schedule base = genome.schedule != null ? genome.schedule : genome.schedule();
            mutated.schedule = base.copy();
            if (!accord.test.impl.directed.schedule.Mutations.apply(accord.test.impl.directed.schedule.Mutations.Operator.LV_ROUND, mutated.schedule, random, genome.plans.size(), options.scheduleOptions()))
                continue;
            java.util.Set<String> changed = new java.util.HashSet<>();
            for (Map.Entry<String, accord.test.impl.directed.schedule.Schedule.RoundGenes> e : mutated.schedule.roundGenes.entrySet())
            {
                accord.test.impl.directed.schedule.Schedule.RoundGenes was = base.roundGenes.get(e.getKey());
                if (was == null || !was.toText().equals(e.getValue().toText())) changed.add(e.getKey());
            }
            Result b = runCatching(mutated);
            accord.test.impl.directed.schedule.Schedule mb = ((accord.test.impl.directed.schedule.RoundEngine) b.director).materialised();
            for (Map.Entry<String, accord.test.impl.directed.schedule.Schedule.RoundGenes> e : ma.roundGenes.entrySet())
            {
                accord.test.impl.directed.schedule.Schedule.RoundGenes other = mb.roundGenes.get(e.getKey());
                if (other != null && !changed.contains(e.getKey())) ++compared;
                if (other != null && !changed.contains(e.getKey()) && !other.toText().equals(e.getValue().toText()))
                    throw new AssertionError(commandLine(null, mutated) + ": round " + e.getKey() + " drew " + other.toText() + " against " + e.getValue().toText() + " before its genome's round(s) " + changed + " were mutated");
            }
            for (Map.Entry<String, String> e : ma.anchorGenes.entrySet())
                if (mb.anchorGenes.containsKey(e.getKey()) && !mb.anchorGenes.get(e.getKey()).equals(e.getValue()))
                    throw new AssertionError(commandLine(null, mutated) + ": anchor " + e.getKey() + " drew " + mb.anchorGenes.get(e.getKey()) + " against " + e.getValue());
            for (Map.Entry<String, String> e : ma.suspectGenes.entrySet())
                if (mb.suspectGenes.containsKey(e.getKey()) && !mb.suspectGenes.get(e.getKey()).equals(e.getValue()))
                    throw new AssertionError(commandLine(null, mutated) + ": suspect " + e.getKey() + " drew " + mb.suspectGenes.get(e.getKey()) + " against " + e.getValue());
        }
        if (compared < 6)
            throw new AssertionError("round-key stability compared only " + compared + " rounds (seed " + seed + ")");
    }

    /**
     * Under the interleaving model, genomes whose anchors are mutated (LV_ANCHOR, several times; and every
     * recovery's anchor made an explicit other-transaction one, {@code T?<unit>o/AC+:d:ONE:any}, void where no Y has a
     * planned recovery) run without error, and their text survives (the gap behind the bug of R's section 15)
     */
    public static void assertAnchorMutationsRun(long seed)
    {
        String narrow = "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 60 -director schedule";
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(seed);
        int mutated = 0;
        for (int i = 0 ; i < 8 ; ++i)
        {
            ScenarioOptions options = ScenarioOptions.fromArgs(i % 2 == 0 ? narrow : narrow.replace("-keys 1", "-keys 2"));
            Genome genome = Genome.random(seed + i, options);
            Genome m = genome.copy("a");
            m.schedule = genome.schedule();
            if (i % 4 == 3)
            {
                for (accord.test.impl.directed.schedule.Schedule.FlowGenes f : m.schedule.flows)
                    if (f.type == accord.test.impl.directed.schedule.Schedule.FlowType.REC) { m.schedule.anchorGenes.put(f.label(), "T?" + random.nextDouble() + "o/" + (random.nextBoolean() ? "AC+" : "CM+") + ":d:ONE:any"); ++mutated; }
            }
            else
            {
                for (int j = 0 ; j < 3 ; ++j)
                    if (accord.test.impl.directed.schedule.Mutations.apply(accord.test.impl.directed.schedule.Mutations.Operator.LV_ANCHOR, m.schedule, random, genome.plans.size(), options.scheduleOptions())) ++mutated;
            }
            String text = m.schedule.toText();
            if (!text.equals(accord.test.impl.directed.schedule.Schedule.parse(text).toText()))
                throw new AssertionError("anchor-mutated schedule does not survive its text form: " + commandLine(null, m));
            try { run(m, new Result()); }
            catch (Throwable t) { throw new AssertionError(commandLine(null, m) + ": an anchor-mutated genome failed", t); }
        }
        if (mutated == 0)
            throw new AssertionError("no anchor was mutated (seed " + seed + ")");
    }

    public static void assertLevelsMaterialised(long seed)
    {
        if (Long.getLong("materialise.seed") != null) seed = Long.getLong("materialise.seed");
        // (materialise.args: other options, for diagnosis; with "-keys 1", the odd runs at 2 keys)
        assertLevelsMaterialised(seed, System.getProperty("materialise.args", "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 60 -director schedule"), 8);
    }

    /** @param narrow the options (with "-keys 1", the odd runs at 2 keys); @param genomes how many, from seed on */
    public static void assertLevelsMaterialised(long seed, String narrow, int genomes)
    {
        for (int i = 0 ; i < genomes ; ++i)
        {
            ScenarioOptions options = ScenarioOptions.fromArgs(i % 2 == 0 ? narrow : narrow.replace("-keys 1", "-keys 2"));
            Genome genome = Genome.random(seed + i, options);
            Result a = runCatching(genome);
            if (!(a.director instanceof accord.test.impl.directed.schedule.RoundEngine))
                throw new AssertionError(commandLine(null, genome) + " did not run the interleaving model");
            Genome explicit = genome.copy("m");
            explicit.schedule = ((accord.test.impl.directed.schedule.RoundEngine) a.director).materialised();
            Result b = runCatching(explicit);
            if (a.decisions != b.decisions || a.decisionHash != b.decisionHash || a.actionHash != b.actionHash)
            {
                Map<String, Integer> sa = new java.util.TreeMap<>(a.director.stats()), sb = new java.util.TreeMap<>(b.director.stats());
                StringBuilder diff = new StringBuilder();
                for (String k : new java.util.TreeSet<>(java.util.Set.copyOf(new ArrayList<String>() {{ addAll(sa.keySet()); addAll(sb.keySet()); }})))
                    if (!java.util.Objects.equals(sa.get(k), sb.get(k)) && !k.startsWith("levels anchor ") && !k.equals("levels per shard")) diff.append("; ").append(k).append(' ').append(sa.get(k)).append('/').append(sb.get(k));
                if (Boolean.getBoolean("materialise.dump"))
                    System.out.println("=== DRAWN\n" + genome.schedule().toText() + "=== MATERIALISED\n" + explicit.schedule.toText() + "=== END");
                throw new AssertionError(commandLine(null, genome) + ": its materialised schedule takes other decisions: " + a.decisions + " (hash " + a.decisionHash + ") against " + b.decisions + " (hash " + b.decisionHash + ")" + diff);
            }
        }
    }

    public static void assertIsolated(long seed)
    {
        String narrow = "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 60";
        ScenarioOptions[] subjects = {
            ScenarioOptions.fromArgs(narrow + " -director schedule"),
            ScenarioOptions.fromArgs(narrow.replace("-keys 1", "-keys 2") + " -director schedule"),
            ScenarioOptions.fromArgs(narrow)
        };
        ScenarioOptions[] others = {
            ScenarioOptions.fromArgs(narrow.replace("-ops 1-2", "-ops 1-3") + " -director schedule -schedule-progress-log 1"),
            ScenarioOptions.fromArgs(narrow.replace("-keys 1", "-keys 3") + " -director schedule"),
            ScenarioOptions.fromArgs("-max-run-seconds 60")
        };
        List<Genome> genomes = new ArrayList<>();
        for (int i = 0 ; i < subjects.length ; ++i)
            for (int j = 0 ; j < 2 ; ++j)
                genomes.add(Genome.random(seed + 31 * i + j, subjects[i]));
        List<Result> first = new ArrayList<>();
        for (Genome genome : genomes)
            first.add(runCatching(genome));
        for (int i = 0 ; i < 24 ; ++i)
            runCatching(Genome.random(~seed + i, others[i % others.length]));
        for (int i = 0 ; i < genomes.size() ; ++i)
        {
            Result a = first.get(i), b = runCatching(genomes.get(i));
            if (a.decisions != b.decisions || a.decisionHash != b.decisionHash || a.actionHash != b.actionHash || !a.features.equals(b.features))
                throw new AssertionError(commandLine(null, genomes.get(i)) + " depends on the runs before it: " + a.decisions + " decisions (hash " + a.decisionHash + ") first, " + b.decisions + " (hash " + b.decisionHash + ") after other runs");
        }
    }

    /**
     * Check that the schedule director's reproducers replay as printed (they carry their generation, and only the
     * options that differ from its defaults), and that one recorded under an earlier generation (without
     * {@code -schedule-defaults}) is rejected as retired
     */
    public static void assertReproducersComplete(long seed)
    {
        RandomSource random = new DefaultRandom(seed);
        for (String args : new String[] { "-director schedule", "-keys 2 -director schedule",
                                          "-director schedule -schedule-progress-log 1 -schedule-meta 1",
                                          "-keys 1-2 -keys-weights 1/2 -director schedule -schedule-defaults 5" })
        {
            Genome genome = Genome.random(random.nextLong(), ScenarioOptions.fromArgs(args));
            String line = genome.options.toArgs() + " -genome " + genome.lineage;
            String replayed = String.join(" ", reproducerArgs(line.split(" +")));
            if (!replayed.equals(line + " -max-run-seconds " + REPLAY_MAX_RUN_SECONDS))
                throw new AssertionError("The reproducer " + line + " does not replay as printed: " + replayed);
        }
        try
        {
            reproducerArgs("-keys 1 -director schedule -genome 1".split(" "));
            throw new AssertionError("A reproducer of an earlier generation (without -schedule-defaults) was not rejected");
        }
        catch (IllegalArgumentException expected)
        {
            if (!expected.getMessage().contains("retired")) throw expected;
        }
    }

    /**
     * Check, for the schedule director, that a genome's schedule made explicit (as a schedule mutation does before
     * mutating it) runs as the schedule drawn from its director seed; and that genomes produced by the schedule
     * director's mutations and crossovers are reproduced from their lineages
     */
    public static void assertScheduleMutationsReproducible(long seed)
    {
        ScenarioOptions narrow = new ScenarioOptions();
        narrow.keys = 1;
        narrow.minOps = 1;
        narrow.maxOps = 2;
        narrow.voteChance = 0.5f;
        narrow.electorateChance = 0.7f;
        narrow.director = ScenarioOptions.DirectorKind.SCHEDULE;
        narrow.resolve();
        assertScheduleMutationsReproducible(seed, narrow);
        // and meta-randomised (see Meta): schedules carry the parameters they were drawn with, in their text form
        ScenarioOptions meta = ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-meta 1");
        RandomSource random = new DefaultRandom(seed);
        for (int i = 0 ; i < 32 ; ++i)
        {
            accord.test.impl.directed.schedule.Schedule schedule = Genome.random(random.nextLong(), meta).schedule();
            String text = schedule.toText();
            if (schedule.meta == null || !text.equals(accord.test.impl.directed.schedule.Schedule.parse(text).toText()))
                throw new AssertionError("meta-randomised schedule does not round trip:\n" + text);
        }
        assertScheduleMutationsReproducible(seed, meta);
        // and without interleaved recoveries (see Schedule.Options#crossRecoveryChance; on by default)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-cross-recoveries 0"));
        // and returning to a run's state to redraw the rest (see Genome#redraw, GoExplore)
        assertRedrawReproducible(seed, narrow);
        // and without slow replies (see Schedule#slow) or scattered late parts (see Schedule.SlotGenes#scatterAt), both on by default
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-local-timeouts 0"));
        // and with every slot's late part scattered, and votes placed by role (see Genome.VoteGenes#resolveByRole)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -vote-roles 1"));
        // and with progress log runs as scheduled events (see Schedule#progressLogSeed)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-progress-log 1"));
        assertRedrawReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-progress-log 1"));
        // and with other entry-point weights (see Schedule.Options#entryWeights), including redraws of the entry point
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-entry-weights 0.45,0.05,0.45,0.05,0.25,0.25,0.25,0.25,0,1,0,0"));
        assertRedrawReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-entry-weights 0.45,0.05,0.45,0.05,0.25,0.25,0.25,0.25,0,1,0,0"));
        // and with other fetch chances by phase
        assertRedrawReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-fetch-chances 0.5,0.5,0.5,1"));
        // and with crashes that take their node down (see Schedule.FlowGenes#crashNode)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-crash-node 0.5"));
        // and with per-shard cuts and fates (see Schedule.SlotGenes#shardShapes), at two keys so that rounds span shards
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-per-shard 0.5 -keys 2"));
        // (the schedule director's own configuration genes, see ScheduleConfig, at two keys)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -keys 2"));
        // (the PreAccept first cuts without their metarandomised profile, and coordinator anchors without theirs)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params preAcceptCutProfileWeights=null,coordinatorAnchorProfileChance=0 -keys 2"));
        // and under levels with pair timestamp genes and PreAccept first-cut weights including NONE (pairTimestamps, preAcceptCuts)
        String witness = " -schedule-params pairTimestampChance=0.5,preAcceptCutWeights=0.4/0.1/0.1/0.1/0.1/0.1/0.1";
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness));
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness + " -keys 2"));
        // and with own-transaction catch-up and crashes at the send (catchUpOwn, crashReplies NONE only)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness + ",levelsCatchUpOwn=true,crashReplyWeights=1/0/0/0/0/0 -keys 2"));
        // and with crashes at drawn reply levels of their round (crashReplies, crashReply genes)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness + ",crashReplyWeights=0.2/0.2/0.15/0.2/0.1/0.15"));
        // and with the coordinator anchor on X's PreAccept delivered QUORUM (a seventh weight)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness + ",coordinatorAnchorWeights=0.4/0.2/0.1/0.1/0.05/0.05/0.1 -keys 2"));
        // and with metarandomised PreAccept first cuts (a per-run profile, materialised as the run's levelsCuts or its absence)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + witness + ",preAcceptCutProfileWeights=0.34/0.33/0.33,coordinatorAnchorProfileChance=0.5 -keys 2"));
        // and with TxnId skew (a per-run scale, materialised as the run's levelsSkew; see TxnIdSkew)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params txnIdSkewWeights=0.25/0.25/0.25/0.25 -keys 2"));
        // and with slow levels (R-gaps.md G3: keyed per round, materialised as a round line's slow= token by LV_ROUND)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params gapShares=1/0/0/0,slowLevelWeights=0.5/0.2/0.2/0.1"));
        // and with coordinator timeouts in round events (G6: a round line's to= token)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params gapShares=0/1/0/1,timeoutDelayWeights=0.5/0.5"));
        // and with reply fates (G1: a round line's rfate= token)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params gapShares=1/1/1/1,replyFateWeights=0.7/0.3"));
        // and with the director's sources (see Sources), with their seeded redraws, at one and two keys
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-sources sorter"));
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-sources sorter -keys 2"));
        // and with the liveness tail's action chance a parameter
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-params tailActionChance=0.7"));
        // and with unplanned flows delivered only once nothing scheduled can proceed, as before Track A3 (see Schedule#unplannedSeed)
        assertScheduleMutationsReproducible(seed, ScenarioOptions.fromArgs(narrow.toArgs() + " -schedule-unplanned 0"));
    }

    /**
     * Scheduled runs whose earlier decisions were perturbed (flips, as {@link Search} and Track D use them; mutations
     * and redraws have the same effect) still run: e.g. a reply the schedule plans to mark slow may already have been
     * marked slow by a perturbation, and the director must then not mark it again (which the simulation rejects)
     * @return the number of perturbed runs
     */
    /**
     * Runs that once livelocked under the fetch gate DISSEMINATED (retired in R-simplify.md P8; replayed under the
     * phase gate, whose liveness tail holds declined fetches as DISSEMINATED held gated ones): T0 stable but blocked on T1, which no flow
     * had decided; the liveness tail kept re-running T0's Waiting entries, and held T1's fetch (the only way it was
     * resolved, by inferring its invalidation) until nothing else was offered, which never happened. They must pass.
     */
    public static void assertFetchGateTailDoesNotStarve()
    {
        String args = "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule -schedule-defaults 5";
        accord.burn.BurnTestBase.ProtocolConfig saved = accord.burn.BurnTestBase.protocolConfig;
        try
        {
            // FaultBench's replica-execution-fixed (not through FaultBench, whose initialisation configures ProtocolModifiers,
            // which cannot be done once another test has used them)
            accord.burn.BurnTestBase.protocolConfig = new accord.burn.BurnTestBase.ProtocolConfig().fastPaths(accord.primitives.TxnId.FastPath.Unoptimised)
                                                      .replicaExecution(accord.api.ProtocolModifiers.ReplicaExecution.ALL).dataStoreDetectsFutureReads(false);
            for (String lineage : new String[] { "-7106851687824262171", "-7780691814698604368" })
            {
                Result result = new Result();
                try
                {
                    run(Genome.parse(lineage, ScenarioOptions.fromArgs(args)), result);
                }
                catch (accord.burn.SimulationException e)
                {
                    throw new AssertionError("genome " + lineage + " failed after " + result.decisions + " decisions", e);
                }
            }
        }
        finally
        {
            accord.burn.BurnTestBase.protocolConfig = saved;
        }
    }

    public static int assertPerturbedSchedulesRun(long seed, int genomes)
    {
        ScenarioOptions narrow = ScenarioOptions.fromArgs("-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -director schedule -max-run-seconds 30");
        RandomSource random = new DefaultRandom(seed);
        int runs = 0;
        for (int i = 0 ; i < genomes ; ++i)
        {
            Genome genome = Genome.random(random.nextLong(), narrow);
            Result base = new Result();
            base.hashDecisions = false;
            run(genome, base);
            if (base.calls <= base.startCalls + 1)
                continue;
            for (int k = 0 ; k < 4 ; ++k)
            {
                long call = base.startCalls + 1 + random.nextLong(base.calls - base.startCalls - 1);
                Genome flipped = genome.flip(call, random.nextLong());
                Result result = new Result();
                result.hashDecisions = false;
                try
                {
                    run(flipped, result);
                }
                catch (Throwable t)
                {
                    throw new AssertionError("Perturbed run failed: " + commandLine(null, flipped), t);
                }
                ++runs;
            }
        }
        return runs;
    }

    private static void assertScheduleMutationsReproducible(long seed, ScenarioOptions narrow)
    {
        RandomSource random = new DefaultRandom(seed);
        for (int i = 0 ; i < 8 ; ++i)
        {
            Genome genome = Genome.random(random.nextLong(), narrow);
            Genome explicit = genome.copy(genome.lineage);
            explicit.schedule = genome.schedule();
            assertSameRun(genome, explicit, "with its schedule made explicit");

            Genome mutated = genome.mutateSchedule(random.nextLong()).mutateConfiguration(random.nextLong())
                                   .crossover(Genome.random(random.nextLong(), narrow).mutateSchedule(random.nextLong()), random.nextLong())
                                   .mutate(random.nextLong()).mutateSchedule(random.nextLong());
            assertSameRun(mutated, Genome.parse(mutated.lineage, narrow), "parsed from its lineage");
        }
    }

    /**
     * A genome redrawn from a call of its run (see {@link Genome#redraw}) runs as it is parsed from its lineage, reaches
     * the same cells (see {@link Cells}) as its parent up to that call, and, redrawn again later, the same as itself
     * up to that later call
     */
    private static void assertRedrawReproducible(long seed, ScenarioOptions narrow)
    {
        RandomSource random = new DefaultRandom(seed);
        for (int i = 0 ; i < 8 ; ++i)
        {
            Genome parent = Genome.random(random.nextLong(), narrow);
            Result parentResult = runWithCells(parent);
            if (parentResult.cells == null || parentResult.cells.calls.size() < 2)
                continue;
            long call = parentResult.cells.calls.getLong(random.nextInt(parentResult.cells.calls.size()));
            Genome child = parent.redraw(call, random.nextLong());
            assertSameRun(child, Genome.parse(child.lineage, narrow), "parsed from its lineage");
            Result childResult = runWithCells(child);
            assertSamePrefix(parent, parentResult, childResult, call);
            if (childResult.cells.calls.size() < 2)
                continue;
            long later = childResult.cells.calls.getLong(childResult.cells.calls.size() - 1);
            if (later <= call)
                continue;
            Genome grandchild = child.redraw(later, random.nextLong());
            assertSameRun(grandchild, Genome.parse(grandchild.lineage, narrow), "parsed from its lineage");
            assertSamePrefix(child, childResult, runWithCells(grandchild), later);
        }
    }

    private static Result runWithCells(Genome genome)
    {
        Result result = new Result();
        result.recordCells = true;
        try { run(genome, result); }
        catch (SimulationException ignore) {}
        return result;
    }

    private static void assertSamePrefix(Genome parent, Result a, Result b, long call)
    {
        for (int i = 0 ; i < a.cells.calls.size() && a.cells.calls.getLong(i) <= call ; ++i)
        {
            if (i >= b.cells.calls.size() || a.cells.calls.getLong(i) != b.cells.calls.getLong(i) || a.cells.cells.getLong(i) != b.cells.cells.getLong(i))
                throw new AssertionError(commandLine(null, parent) + " redrawn from call " + call + " does not return to the same state (cell " + i + ')');
        }
    }

    private static void assertSameRun(Genome a, Genome b, String what)
    {
        Result first = runCatching(a), second = runCatching(b);
        if (first.decisions != second.decisions || first.decisionHash != second.decisionHash || !first.features.equals(second.features))
            throw new AssertionError(commandLine(null, a) + " does not run the same " + what + ": " + first.decisions + " decisions (hash " + first.decisionHash + ") vs " + second.decisions + " (hash " + second.decisionHash + ')');
    }

    private static Result runCatching(Genome genome)
    {
        Result result = new Result();
        try { run(genome, result); }
        catch (SimulationException ignore) {}
        return result;
    }

    /**
     * @return the command line that reproduces a run of the genome
     * @param config the name of the {@link FaultBench} configuration, if any
     */
    static String commandLine(@Nullable String config, Genome genome)
    {
        String options = genome.options.toArgs();
        return "DirectedBurn" + (config == null ? "" : " -config " + config) + (options.isEmpty() ? "" : ' ' + options) + " -genome " + genome.lineage;
    }

    /**
     * Run the seed, then {@code count} further times each with random flips of the main phase decisions (see
     * {@link Flips#random}), continuing after any failure
     * @return the failing genomes
     */
    static List<Genome> explore(long seed, ScenarioOptions options, int count, int maxFlips)
    {
        List<Genome> failures = new ArrayList<>();
        Genome genome = Genome.random(seed, options);
        Result baseline;
        try { baseline = run(genome); }
        catch (SimulationException e) { failures.add(genome); return failures; }

        RandomSource random = new DefaultRandom(seed);
        for (int i = 0 ; i < count ; ++i)
        {
            Genome flipped = genome.flip(Flips.random(random, baseline, maxFlips));
            try { run(flipped); }
            catch (SimulationException e) { failures.add(flipped); }
        }
        return failures;
    }

    /**
     * @return the command line's arguments, as a reproducer's (with {@code -genome}) means them: options it lacks
     *         take the values they had when it was recorded (see {@link ScenarioOptions#reproducerArgs}); a
     *         reproducer printed by this version carries every such option, so it is unchanged; and unless it gives
     *         a CPU limit, a generous one ({@link #REPLAY_MAX_RUN_SECONDS})
     */
    static String[] reproducerArgs(String[] args)
    {
        if (!Arrays.asList(args).contains("-genome"))
            return args;
        String line = ScenarioOptions.reproducerArgs(String.join(" ", args)).trim();
        // (the CPU limit is a search budget, not part of the run, and a fresh JVM's first runs are several times slower)
        if (!(line + ' ').contains("-max-run-seconds "))
            line += " -max-run-seconds " + REPLAY_MAX_RUN_SECONDS;
        return line.split(" +");
    }

    /** the CPU limit of a replayed reproducer's run, unless it gives one (see {@link #reproducerArgs}) */
    static final int REPLAY_MAX_RUN_SECONDS = 30;

    public static void main(String[] args)
    {
        args = reproducerArgs(args);
        int count = 1, explore = 0, maxFlips = 1;
        List<String> genomes = new ArrayList<>();
        Flips flips = null;
        String config = null;
        Schedule schedule = null;
        LongStream seeds = LongStream.generate(ThreadLocalRandom.current()::nextLong);
        ScenarioOptions options = new ScenarioOptions();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            if (options.parse(args[i], args[i + 1]))
                continue;

            switch (args[i])
            {
                default: throw illegalArgument("Invalid option: " + args[i]);
                case "-c": count = Integer.parseInt(args[i + 1]); break;
                case "-s": seeds = Stream.of(args[i + 1].split(",")).mapToLong(Long::parseLong); count = -1; break;
                case "-loop-seed":
                case "--loop-seed": seeds = LongStream.generate(new DefaultRandom(Long.parseLong(args[i + 1]))::nextLong); break;
                case "-explore": explore = Integer.parseInt(args[i + 1]); break;
                case "-flips": flips = Flips.parse(args[i + 1]); break;
                case "-genome": genomes.add(args[i + 1]); count = -1; seeds = LongStream.empty(); break;
                case "-flips-per-run": maxFlips = Integer.parseInt(args[i + 1]); break;
                case "-config": config = args[i + 1]; FaultBench.config(config).apply(); break;
                case "-schedule-file":
                    try { schedule = Schedule.parse(new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(args[i + 1])))); }
                    catch (IOException e) { throw new UncheckedIOException(e); }
                    break;
            }
        }
        options.resolve();
        for (String lineage : genomes)
        {
            Genome genome = Genome.parse(lineage, options);
            if (flips != null)
                genome = genome.flip(flips);
            logger.info("Running {}", genome);
            Result result = new Result();
            result.schedule = schedule;
            run(genome, result);
        }
        if (count > 0)
            seeds = seeds.limit(count);

        if (explore > 0)
        {
            int exploreCount = explore, exploreMaxFlips = maxFlips;
            List<Genome> failures = new ArrayList<>();
            seeds.forEach(seed -> failures.addAll(explore(seed, options, exploreCount, exploreMaxFlips)));
            String exploreConfig = config;
            logger.info("Exploration found {} failures{}", failures.size(), failures.stream().map(g -> "\n" + commandLine(exploreConfig, g)).collect(Collectors.joining()));
            if (!failures.isEmpty())
                System.exit(1);
        }
        else
        {
            Flips runFlips = flips;
            seeds.forEach(seed -> {
                Genome genome = Genome.random(seed, options);
                run(runFlips == null ? genome : genome.flip(runFlips));
            });
        }
    }
}
