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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.api.ProtocolModifiers.Faults;
import accord.api.ProtocolModifiers.Faults.Fault;
import accord.local.Node;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the directed burn test's harness that do not run simulations (which must run from
 * {@link accord.burn.DirectedBurnTest}, so that {@link accord.burn.BurnTestBase} configures the protocol first).
 */
public class DirectedHarnessTest
{
    static ScenarioOptions narrow()
    {
        ScenarioOptions options = new ScenarioOptions();
        options.parse("-keys", "1");
        options.parse("-ops", "1-3");
        options.parse("-votes", "0.5");
        options.parse("-gates", "0.3");
        return options.resolve();
    }

    /**
     * Unrewarded features (e.g. branch events at held-out faults' sites) are counted, but neither make a run novel nor
     * count towards rarity, whether alone, in temporal features or in conjunctions
     */
    @Test
    public void unrewardedFeaturesDoNotGuideSearch()
    {
        FeatureCounts counts = new FeatureCounts(FeatureCounts.parseUnrewarded("@unseen-sites"));
        Map<String, Long> run = new LinkedHashMap<>();
        run.put("T0:RECOVER_AWAIT_REPLY_REJECT", 1L);
        run.put("<T0:RECOVER_RELIES_ON_COORD_VOTE < T1:PREACCEPT", 2L);
        FeatureCounts.Hashed first = counts.record(run);
        assertTrue(!first.novel, "a run with only unrewarded features is not novel");
        for (int i = 0 ; i < first.features.length ; ++i)
            assertTrue(!first.isRewarded(i));

        run.put("T0:fast-chosen", 3L);
        FeatureCounts.Hashed second = counts.record(run);
        assertTrue(second.novel, "a new rewarded feature makes a run novel");
        int rewarded = 0;
        for (int i = 0 ; i < second.features.length ; ++i)
            if (second.isRewarded(i)) ++rewarded;
        // the rewarded base feature only: its conjunction with the unrewarded (non-temporal) feature is unrewarded
        assertEquals(1, rewarded);
        assertEquals(2, counts.count(second.features[0]), "unrewarded features are still counted");

        // by default every feature is rewarded
        FeatureCounts all = new FeatureCounts();
        assertTrue(all.record(Map.of("T0:RECOVER_AWAIT_REPLY_REJECT", 1L)).novel);
    }

    @Test
    public void genomeLineageRoundTrip()
    {
        ScenarioOptions options = narrow();
        RandomSource random = new DefaultRandom(1);
        for (int i = 0 ; i < 200 ; ++i)
        {
            Genome genome = Genome.random(random.nextLong(), options);
            for (int j = random.nextInt(5) ; j > 0 ; --j)
                genome = random.nextBoolean() ? genome.mutate(random.nextLong()) : genome.flip(random.nextInt(100), random.nextLong());

            Genome parsed = Genome.parse(genome.lineage, options);
            assertEquals(genome.toString(), parsed.toString());
            assertEquals(genome.flips, parsed.flips);
            assertSame(options, parsed.options);
        }
    }

    @Test
    public void mutationsRespectOptions()
    {
        ScenarioOptions options = narrow();
        RandomSource random = new DefaultRandom(2);
        Genome genome = Genome.random(random.nextLong(), options);
        for (int i = 0 ; i < 1000 ; ++i)
        {
            genome = genome.mutate(random.nextLong());
            assertSame(options, genome.options);
            assertEquals(options.keys, genome.keyCount);
            assertTrue(genome.plans.size() >= options.minOps && genome.plans.size() <= options.maxOps, genome::toString);
            assertTrue(genome.flips.isEmpty());
        }
    }

    @Test
    public void scenarioOptionsArgsRoundTrip()
    {
        ScenarioOptions options = narrow();
        options.parse("-electorates", "0.7");
        options.parse("-single-recovery", "false");
        options.parse("-max-run-seconds", "5");
        String[] args = options.toArgs().split(" ");
        ScenarioOptions parsed = new ScenarioOptions();
        for (int i = 0 ; i < args.length ; i += 2)
            assertTrue(parsed.parse(args[i], args[i + 1]), args[i]);
        assertEquals(options.toArgs(), parsed.resolve().toArgs());
        assertEquals("", new ScenarioOptions().toArgs());
    }

    @Test
    public void uniqueTimesValidatesPolicy()
    {
        Node.Id id = new Node.Id(1);
        DirectedUniqueTimes minimum = new DirectedUniqueTimes(id, () -> 10, (node, kind, greaterThan, min) -> min);
        long first = minimum.uniqueNow(0);
        long second = minimum.uniqueNow(0);
        assertTrue(first >= 10 && second > first);
        assertTrue(minimum.uniqueStale(5) > 5);

        DirectedUniqueTimes notGreater = new DirectedUniqueTimes(id, () -> 10, (node, kind, greaterThan, min) -> greaterThan);
        assertThrows(IllegalStateException.class, () -> notGreater.uniqueNow(20));

        DirectedUniqueTimes repeats = new DirectedUniqueTimes(id, () -> 10, (node, kind, greaterThan, min) -> kind == DirectedUniqueTimes.Kind.NOW ? min : 100);
        repeats.uniqueStale(50);
        assertThrows(IllegalStateException.class, () -> repeats.uniqueStale(50));

        DirectedUniqueTimes notMonotonic = new DirectedUniqueTimes(id, () -> 10, (node, kind, greaterThan, min) -> kind == DirectedUniqueTimes.Kind.NOW ? 20 : min);
        notMonotonic.uniqueNow(0);
        assertThrows(IllegalStateException.class, () -> notMonotonic.uniqueNow(0));
    }

    @Test
    public void reservoirSamplesUniformly()
    {
        RandomSource random = new DefaultRandom(3);
        List<Integer> items = List.of(0, 1, 2, 3);
        int[] counts = new int[items.size()];
        int draws = 30_000;
        for (int i = 0 ; i < draws ; ++i)
            ++counts[Reservoir.sample(random, items, item -> item != 2)];
        assertEquals(0, counts[2]);
        for (int i : new int[] { 0, 1, 3 })
            Assertions.assertEquals(draws / 3.0, counts[i], draws * 0.02, "item " + i);
        Assertions.assertNull(Reservoir.sample(random, items, item -> false));
        Assertions.assertNull(Reservoir.sampleNonNull(random, null, null));
    }

    /**
     * Every {@link Fault} must enable a distinct set of {@link Faults} fields via {@link Faults#unsafeSet}, and every
     * field must be enabled by some fault (so that the fault list and {@code unsafeSet} cannot drift apart)
     */
    @Test
    public void everyFaultControlsItsOwnFields() throws IllegalAccessException
    {
        List<Field> fields = new java.util.ArrayList<>();
        for (Field field : Faults.class.getFields())
        {
            if (field.getType() == boolean.class && Modifier.isStatic(field.getModifiers()))
                fields.add(field);
        }

        Map<Set<String>, Fault> enabledBy = new HashMap<>();
        Set<String> covered = new TreeSet<>();
        try
        {
            for (Fault fault : Fault.values())
            {
                Faults.unsafeSet(EnumSet.of(fault));
                Set<String> enabled = new TreeSet<>();
                for (Field field : fields)
                {
                    if (field.getBoolean(null))
                        enabled.add(field.getName());
                }
                assertTrue(!enabled.isEmpty(), fault + " enables no field");
                Fault previous = enabledBy.put(enabled, fault);
                Assertions.assertNull(previous, fault + " and " + previous + " enable the same fields " + enabled);
                covered.addAll(enabled);
            }

            Faults.unsafeSet(EnumSet.noneOf(Fault.class));
            for (Field field : fields)
            {
                Assertions.assertFalse(field.getBoolean(null), field.getName() + " is enabled with no faults");
                assertTrue(covered.contains(field.getName()), field.getName() + " is enabled by no fault");
            }
        }
        finally
        {
            Faults.unsafeSet(EnumSet.noneOf(Fault.class));
        }
    }

    @Test
    public void parallelBenchStatistics()
    {
        // (only the nested Stats class: FaultBench's initialisation configures ProtocolModifiers, see the class comment)
        assertEquals(7.3778, ParallelBench.Stats.chiSquaredQuantile(0.975, 2), 1e-3);
        assertEquals(0.4844, ParallelBench.Stats.chiSquaredQuantile(0.025, 4), 1e-3);
        assertEquals(34.170, ParallelBench.Stats.chiSquaredQuantile(0.975, 20), 1e-2);
        // equal rates: d1 = 5 in t, d2 = 5 in t is unremarkable; d1 = 0 in t, d2 = 10 in t is not (p = 2 / 2^10)
        assertEquals(1, ParallelBench.Stats.equalRatesP(5, 100, 5, 100), 1e-9);
        assertEquals(2.0 / 1024, ParallelBench.Stats.equalRatesP(0, 100, 10, 100), 1e-9);
        assertEquals(1, ParallelBench.Stats.equalRatesP(0, 100, 0, 100), 1e-9);
    }

    @Test
    public void epochChanges()
    {
        // two shards; the scenario's key is in the first, whose electorate excludes node 5
        accord.primitives.Range[] ranges = accord.impl.PrefixedIntHashKey.ranges(0, 0, 1 << 16, 2);
        accord.api.RoutingKey key = accord.impl.PrefixedIntHashKey.key(0, 0, 100).toUnseekable();
        accord.utils.SortedArrays.SortedArrayList<Node.Id> replicas = accord.utils.SortedArrays.SortedArrayList.copyUnsorted(ids(1, 2, 3, 4, 5), Node.Id[]::new);
        accord.topology.Shard keyShard = accord.topology.Shard.create(ranges[0], replicas, new TreeSet<>(ids(1, 2, 3, 4)));
        accord.topology.Shard otherShard = accord.topology.Shard.create(ranges[1], replicas, new TreeSet<>(ids(1, 2, 3, 4, 5)));
        accord.topology.Topology topology = new accord.topology.Topology(1, keyShard, otherShard);
        List<Node.Id> nodes = ids(1, 2, 3, 4, 5, 6);

        for (long seed = 0 ; seed < 50 ; ++seed)
        {
            for (EpochChanges.Kind kind : EpochChanges.Kind.values())
            {
                EpochChanges.Genes genes = new EpochChanges.Genes();
                genes.kind = kind;
                genes.trigger = EpochChanges.Trigger.SUBMITTED;
                genes.seed = seed;
                // node 5 coordinates a plan: it is a replica but not an elector of the key's shard
                EpochChanges.Change change = EpochChanges.next(topology, genes, nodes, ids(5), List.of(key));
                Assertions.assertNotNull(change, kind + " " + seed);
                accord.topology.Topology next = change.topology;
                assertEquals(2, next.epoch());
                assertSame(otherShard, next.shards().get(1), "only the key's shard changes");
                accord.topology.Shard changed = next.shards().get(0);
                if (kind == EpochChanges.Kind.ELECTORATE)
                {
                    assertEquals(keyShard.nodes, changed.nodes);
                    Assertions.assertNotEquals(electorate(keyShard), electorate(changed));
                    assertTrue(changed.fastPathElectorateSize >= changed.recoveryQuorumSize);
                    // the roles: the replicas whose elector status changed
                    Set<Node.Id> flipped = new TreeSet<>(electorate(keyShard));
                    flipped.removeAll(electorate(changed));
                    Set<Node.Id> added = new TreeSet<>(electorate(changed));
                    added.removeAll(electorate(keyShard));
                    flipped.addAll(added);
                    assertEquals(flipped, change.flipped);
                    assertTrue(change.leaving.isEmpty() && change.joining.isEmpty());
                }
                else
                {
                    // one replica replaced by node 6, which takes its place in the electorate (if any)
                    assertEquals(5, changed.nodes.size());
                    assertTrue(changed.nodes.contains(ids(6).get(0)));
                    assertEquals(electorate(keyShard).size(), electorate(changed).size());
                    assertEquals(new TreeSet<>(ids(6)), change.joining);
                    assertEquals(1, change.leaving.size());
                    assertTrue(keyShard.nodes.containsAll(change.leaving) && !changed.nodes.containsAll(change.leaving));
                }
            }
        }
    }

    private static List<Node.Id> ids(int ... ids)
    {
        List<Node.Id> result = new java.util.ArrayList<>();
        for (int id : ids) result.add(new Node.Id(id));
        return result;
    }

    private static Set<Node.Id> electorate(accord.topology.Shard shard)
    {
        Set<Node.Id> electorate = new TreeSet<>();
        for (Node.Id id : shard.nodes)
            if (shard.isInFastPath(id)) electorate.add(id);
        return electorate;
    }

    /** the interleaving model's thresholds and roles (see schedule.LevelsTest) */
    @org.junit.jupiter.api.Test
    public void levels()
    {
        accord.test.impl.directed.schedule.LevelsTest test = new accord.test.impl.directed.schedule.LevelsTest();
        test.table();
        test.inferenceAgrees();
        test.ranks();
        test.testLevelsMutations();
        test.testLevelsRelaxAndMinimise();
        test.roundKeysStable();
        test.headRoleFirst();
        try { test.coordinationKindsClassified(); } catch (Exception e) { throw new AssertionError(e); }
    }
}
