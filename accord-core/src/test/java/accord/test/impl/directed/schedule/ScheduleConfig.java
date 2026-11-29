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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.test.impl.directed.Plan;
import accord.test.impl.directed.Scenario;
import accord.topology.Shard;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * The schedule director's configuration genes (Track R's proposal 8, the user's decision of 2026-11-24): each
 * transaction's coordinator by role, its injected PreAccept votes by role, and each shard's fast-path electorate,
 * keyed and role-relative, with named weights, instead of Scenario's genome (whose draws are id-biased and depend on
 * Scenario-only genes). Always drawn (the source SCENARIO was retired, R-simplify.md P8); Scenario's own behaviour is unchanged
 * (its {@link Scenario#configOverride} is null unless the schedule director sets it).
 */
public final class ScheduleConfig implements Scenario.ConfigOverride
{
    // (where a transaction's coordinator is: Roles.COORDINATOR, REPLICA, NON_REPLICA (void, falling back to REPLICA, if
    //  every node replicates one of its keys), Y_COORD (the coordinator of the latest earlier
    //  transaction sharing a key; void if none); the roles a dissenting vote is placed at: Roles.VOTES, X_COORD,
    //  Y_COORD, ELECTOR, NON_ELECTOR, ANY; R-simplify.md P5)

    /** a transaction's configuration genes (text: {@code txn <op> coord=<ROLE>:<index> [votes=<u>:<seed>:<reject>:<far>]}) */
    public static final class TxnConfig
    {
        public Roles.Role coordinatorRole = Roles.Role.REPLICA;
        public int coordinatorIndex;
        /** whether the transaction has injected votes; then the count quantile, the seed of their roles, members and kinds, and the kinds' chances */
        public boolean votes;
        public float voteCount;
        public long voteSeed;
        public float rejectChance, farChance;

        TxnConfig copy()
        {
            TxnConfig copy = new TxnConfig();
            copy.coordinatorRole = coordinatorRole;
            copy.coordinatorIndex = coordinatorIndex;
            copy.votes = votes;
            copy.voteCount = voteCount;
            copy.voteSeed = voteSeed;
            copy.rejectChance = rejectChance;
            copy.farChance = farChance;
            return copy;
        }

        String toText(int op)
        {
            String s = "txn " + op + " coord=" + Roles.COORDINATOR.label(coordinatorRole) + ':' + coordinatorIndex;
            if (votes) s += " votes=" + voteCount + ':' + voteSeed + ':' + rejectChance + ':' + farChance;
            return s;
        }

        static TxnConfig parse(String[] tokens)
        {
            TxnConfig config = new TxnConfig();
            for (int i = 2 ; i < tokens.length ; ++i)
            {
                String token = tokens[i];
                int eq = token.indexOf('=');
                String key = token.substring(0, eq);
                String[] f = token.substring(eq + 1).split(":");
                switch (key)
                {
                    default: throw new IllegalArgumentException(token);
                    case "coord": config.coordinatorRole = Roles.COORDINATOR.parse(f[0]); config.coordinatorIndex = Integer.parseInt(f[1]); break;
                    case "votes":
                        config.votes = true;
                        config.voteCount = Float.parseFloat(f[0]);
                        config.voteSeed = Long.parseLong(f[1]);
                        config.rejectChance = Float.parseFloat(f[2]);
                        config.farChance = Float.parseFloat(f[3]);
                        break;
                }
            }
            return config;
        }
    }

    /** a shard's electorate gene: the size's excess over the minimum, and the seed choosing its members (text: {@code electorate <i> <excess>:<seed>}) */
    public static final class ElectorateGenes
    {
        public int excess;
        public long seed;
    }

    /** draw a transaction's configuration genes */
    static TxnConfig drawTxn(RandomSource random, Schedule.Options options)
    {
        TxnConfig config = new TxnConfig();
        config.coordinatorRole = Schedule.pick(random, Roles.COORDINATOR.values(), options.coordinatorRoleWeights);
        config.coordinatorIndex = random.nextInt(1 << 16);
        drawVotes(random, options, config);
        return config;
    }

    static void drawVotes(RandomSource random, Schedule.Options options, TxnConfig config)
    {
        config.votes = options.voteChance > 0 && random.decide(options.voteChance);
        if (!config.votes) return;
        config.voteCount = random.nextFloat();
        config.voteSeed = random.nextLong();
        // (as Genome.VoteGenes draws them)
        config.rejectChance = random.decide(options.voteRejectDrawChance) ? random.nextFloat() * options.voteMaxRejectChance : 0f;
        config.farChance = random.nextFloat();
    }

    /** draw a shard's electorate gene: with {@link Schedule.Options#electorateChance}, else null (the full electorate) */
    static @Nullable ElectorateGenes drawElectorate(RandomSource random, Schedule.Options options)
    {
        if (!(options.electorateChance > 0 && random.decide(options.electorateChance)))
            return null;
        ElectorateGenes genes = new ElectorateGenes();
        genes.excess = Schedule.index(random, options.electorateExcessWeights);
        genes.seed = random.nextLong();
        return genes;
    }

    /** draw a schedule's configuration genes (drawn last) */
    static void draw(RandomSource random, Schedule.Options options, Schedule schedule, int txnCount)
    {
        schedule.txnConfig = new ArrayList<>();
        for (int op = 0 ; op < txnCount ; ++op)
            schedule.txnConfig.add(drawTxn(random, options));
        schedule.electorates = new ElectorateGenes[Math.max(1, options.electorateGenes)];
        for (int i = 0 ; i < schedule.electorates.length ; ++i)
            schedule.electorates[i] = drawElectorate(random, options);
    }

    /**
     * @return the shard's electorate under the genes (see {@link ElectorateGenes}): null to keep the full electorate
     * @param index the shard's index in the topology
     * @param minSize the smallest electorate the shard allows
     */
    public static @Nullable SortedSet<Id> electorate(Schedule schedule, int index, Shard shard, int minSize)
    {
        if (schedule.electorates == null) return null;
        ElectorateGenes genes = schedule.electorates[index % schedule.electorates.length];
        if (genes == null || minSize >= shard.nodes.size()) return null;
        int size = Math.min(shard.nodes.size() - 1, minSize + genes.excess);
        List<Id> electorate = new ArrayList<>(shard.nodes);
        RandomSource random = new DefaultRandom(genes.seed);
        while (electorate.size() > size)
            electorate.remove(random.nextInt(electorate.size()));
        return new TreeSet<>(electorate);
    }

    final Schedule schedule;
    final Schedule.Options options;
    /** the replicas of a transaction's keys (from the topology, its electorates aside) */
    final Function<int[], SortedSet<Id>> replicasOf;
    /** counts of what the genes did (merged into the director's stats once it is attached) */
    final Map<String, Integer> counts = new TreeMap<>();
    private @Nullable Map<String, Integer> sink;

    public ScheduleConfig(Schedule schedule, Schedule.Options options, Function<int[], SortedSet<Id>> replicasOf)
    {
        this.schedule = schedule;
        this.options = options;
        this.replicasOf = replicasOf;
    }

    void count(String what)
    {
        (sink != null ? sink : counts).merge(what, 1, Integer::sum);
    }

    /** send the counts to the director's (see {@link ScheduleDirector#attach}) */
    void attach(Map<String, Integer> sink)
    {
        counts.forEach((k, v) -> sink.merge(k, v, Integer::sum));
        counts.clear();
        this.sink = sink;
    }

    private TxnConfig of(int op)
    {
        return schedule.txnConfig != null && op < schedule.txnConfig.size() ? schedule.txnConfig.get(op) : new TxnConfig();
    }

    @Override
    public Id coordinator(int op, int[] keys, int previousConflicting, Id[] coordinators, List<Id> nodes)
    {
        TxnConfig config = of(op);
        SortedSet<Id> replicas = replicasOf.apply(keys);
        List<Id> candidates = new ArrayList<>();
        Roles.Role role = config.coordinatorRole;
        switch (role)
        {
            default: throw new AssertionError();
            case NON_REPLICA:
                for (Id id : nodes) if (!replicas.contains(id)) candidates.add(id);
                break;
            case Y_COORD:
                if (previousConflicting >= 0 && coordinators[previousConflicting] != null) candidates.add(coordinators[previousConflicting]);
                break;
            case REPLICA:
                break;
        }
        if (candidates.isEmpty())
        {
            if (role != Roles.Role.REPLICA) count("config coordinator " + Roles.COORDINATOR.label(role) + " void");
            role = Roles.Role.REPLICA;
            for (Id id : nodes) if (replicas.contains(id)) candidates.add(id);
            if (candidates.isEmpty()) candidates.addAll(nodes);
        }
        count("config coordinator " + Roles.COORDINATOR.label(role));
        return candidates.get(config.coordinatorIndex % candidates.size());
    }

    @Override
    public @Nullable Map<Id, Plan.Vote> votes(int op, List<Shard> shards, Id coordinator, Id[] coordinators)
    {
        TxnConfig config = of(op);
        if (!config.votes) return null;
        List<Id> replicas = new ArrayList<>(new TreeSet<>(nodesOf(shards)));
        RandomSource random = new DefaultRandom(config.voteSeed);
        int kind = Schedule.index(random, options.voteCountWeights);
        int count = Math.min(replicas.size(), kind == 0 ? 1 : kind == 1 ? 2 : 1 + (int) (config.voteCount * replicas.size()));
        Map<Id, Plan.Vote> votes = new LinkedHashMap<>();
        Roles.Role[] roles = Roles.VOTES.values();
        while (votes.size() < count)
        {
            List<List<Id>> free = new ArrayList<>();
            float[] weights = new float[roles.length];
            for (int r = 0 ; r < roles.length ; ++r)
            {
                List<Id> of = new ArrayList<>();
                for (Id id : replicas)
                    if (!votes.containsKey(id) && hasRole(roles[r], id, shards, coordinator, coordinators)) of.add(id);
                free.add(of);
                weights[r] = of.isEmpty() ? 0 : options.voteRoleWeights[r];
            }
            float total = 0;
            for (float w : weights) total += w;
            if (total <= 0) break;
            int r = java.util.Arrays.asList(roles).indexOf(Schedule.pick(random, roles, weights));
            List<Id> pick = free.get(r);
            votes.put(pick.get(random.nextInt(pick.size())), random.decide(config.rejectChance) ? Plan.Vote.REJECT : random.decide(config.farChance) ? Plan.Vote.BUMP_FAR : Plan.Vote.BUMP);
            count("config vote " + Roles.VOTES.label(r));
        }
        return votes;
    }

    private static List<Id> nodesOf(List<Shard> shards)
    {
        List<Id> nodes = new ArrayList<>();
        for (Shard shard : shards) nodes.addAll(shard.nodes);
        return nodes;
    }

    private static boolean hasRole(Roles.Role role, Id id, List<Shard> shards, Id coordinator, Id[] coordinators)
    {
        switch (role)
        {
            default: throw new AssertionError();
            case X_COORD: return id.equals(coordinator);
            case Y_COORD:
                for (Id c : coordinators) if (c != null && c.equals(id) && !id.equals(coordinator)) return true;
                return false;
            case ELECTOR:
            case NON_ELECTOR:
            {
                boolean elector = false;
                for (Shard shard : shards) if (shard.contains(id) && shard.isInFastPath(id)) elector = true;
                return elector == (role == Roles.Role.ELECTOR);
            }
            case ANY: return true;
        }
    }
}
