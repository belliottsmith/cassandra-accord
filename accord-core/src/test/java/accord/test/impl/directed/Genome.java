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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.test.impl.directed.Plan.CoordinatorOverlap;
import accord.test.impl.directed.Plan.CoordinatorRole;
import accord.test.impl.directed.Plan.Gate;
import accord.test.impl.directed.Plan.GateEvent;
import accord.test.impl.directed.Plan.QuorumOverlap;
import accord.test.impl.directed.Plan.RaceTrigger;
import accord.test.impl.directed.Plan.RecoveryShape;
import accord.test.impl.directed.Plan.Shape;
import accord.test.impl.directed.Plan.SubmitAfter;
import accord.test.impl.directed.Plan.Target;
import accord.test.impl.directed.Plan.TxnIdOrder;
import accord.test.impl.directed.Plan.Vote;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.test.impl.directed.schedule.Mutations;
import accord.test.impl.directed.schedule.Schedule;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.utils.RandomSource.mixSeed;

/**
 * An explicit description of a directed burn test run, so that runs may be mutated (for guided search):
 *  - {@code baseSeed} determines the topology, protocol configuration and cluster randomness;
 *  - {@code directorSeed} determines the director's otherwise random choices (e.g. the order of message delivery);
 *  - the {@link PlanGenes} of each transaction, including the votes of its replicas and any gates;
 *  - the lagging replicas;
 *  - any decisions to override ({@code flips}, see {@link Flips}); and
 *  - for the schedule director, its explicit {@link Schedule} once mutated (until then, the schedule is drawn from
 *    {@code directorSeed}).
 *
 * Every genome is reproducible from its lineage: the seed it was generated from, followed by the (deterministic)
 * mutations applied to it, e.g. {@code "123/m456/f78:910"}, together with the {@link ScenarioOptions} it was generated
 * with (e.g. {@code -keys} and {@code -ops}), which also restrict its mutations and how it is run. The parts of a
 * lineage are:
 *  - {@code m<seed>}: structural mutations ({@link #mutate});
 *  - {@code f<call>:<seed>}: a flip ({@link #flip});
 *  - {@code r<call>:<seed>}: for the schedule director, the rest of the run redrawn from the call ({@link #redraw});
 *  - {@code s<seed>}: schedule mutations ({@link #mutateSchedule}, see {@link Mutations});
 *  - {@code c<seed>}: mutations of the configuration the schedule director uses ({@link #mutateConfiguration});
 *  - {@code x<seed>(<lineage>)}: a crossover with the genome of the nested lineage ({@link #crossover});
 *  - {@code S{<path>}}: the schedule of the file (in the text form of {@link Schedule#toText}), e.g. a schedule
 *    extracted from a reproducer, to seed a search with ({@link #withSchedule}).
 */
public class Genome
{
    /**
     * The genes of a single transaction (see {@link Plan})
     */
    public static class PlanGenes implements Cloneable
    {
        int[] keys;
        boolean isWrite, readsWrites;
        /** a write that reads none of its keys (-blind-writes; Track A R52): implies !readsWrites */
        boolean blind;
        /** the transaction's role in the bank workload ({@code -bank}, Track R Part F): NONE for a list operation */
        Bank bank = Bank.NONE;
        /** an audit held back until every other transaction has its outcome ({@code -bank-final-audit}): the last plan only */
        boolean finalAudit;
        @Nullable Phase phase;
        Target target;
        Shape shape;
        boolean stop;
        int recoverAfter;
        SubmitAfter submitAfter;
        int leak;
        RecoveryShape recoveryShape = RecoveryShape.NONE;
        /** only with {@link ScenarioOptions#recoveryCoordinatorChance} */
        Plan.OtherCoordinator otherCoordinator = Plan.OtherCoordinator.ANY;
        int recoverers;
        RaceTrigger raceTrigger;
        CoordinatorRole coordinatorRole;
        /** index (modulo the number of nodes) of the coordinating node */
        int coordinator;
        /** how this plan's controlled replica set should relate to the previous conflicting plan's */
        QuorumOverlap quorumOverlap = QuorumOverlap.ANY;
        /** whether this plan's controlled replica set should include or exclude the previous conflicting plan's coordinator */
        CoordinatorOverlap coordinatorOverlap = CoordinatorOverlap.ANY;
        /** how this plan's TxnId should be ordered relative to the previous plan's */
        TxnIdOrder txnIdOrder = TxnIdOrder.INCREASING;
        /** whether lagging replicas receive this transaction's messages late */
        boolean lags;
        /** if non-null, the votes of (some of) the transaction's replicas */
        @Nullable VoteGenes votes;
        List<Gate> gates = new ArrayList<>();

        PlanGenes copy()
        {
            try
            {
                PlanGenes copy = (PlanGenes) clone();
                copy.keys = keys.clone();
                copy.votes = votes == null ? null : votes.copy();
                copy.gates = new ArrayList<>(gates);
                return copy;
            }
            catch (CloneNotSupportedException e)
            {
                throw new AssertionError(e);
            }
        }

        /** restore the invariants between genes, e.g. after a mutation */
        void normalise(int op, List<PlanGenes> allPlans, ScenarioOptions options, boolean competingRecoveries)
        {
            int planCount = allPlans.size();
            if (stop && phase == null) phase = Phase.PRE_ACCEPT;
            if (!stop) { shape = Shape.MINIMAL; leak = 0; recoverers = 0; recoveryShape = RecoveryShape.NONE; }
            if (stop && recoverers == 0) recoverers = 1;
            if (stop) recoverers = competingRecoveries ? Math.min(2, recoverers) : 1;
            if (shape != Shape.MINIMAL) leak = 0;
            if (finalAudit && (op != planCount - 1 || bank != Bank.AUDIT)) finalAudit = false;
            if (bank == Bank.TRANSFER) isWrite = true;
            if (bank == Bank.AUDIT) isWrite = false;
            if (!isWrite) readsWrites = false;
            if (!isWrite) blind = false;
            if (blind) readsWrites = false;
            if (op == 0) { submitAfter = SubmitAfter.PREVIOUS_SUBMITTED; quorumOverlap = QuorumOverlap.ANY; coordinatorOverlap = CoordinatorOverlap.ANY; txnIdOrder = TxnIdOrder.INCREASING; }
            gates.removeIf(gate -> gate.other == op || gate.other >= planCount
                                   || (gate.event.isOfRecovery() && !allPlans.get(gate.other).stop)
                                   || (gate.event == GateEvent.RECOVERY_REDECIDED && allPlans.get(gate.other).recoverers < 2)
                                   || (gate.isRecoveryStart() && (!stop || (gate.competing && recoverers < 2)))
                                   || (gate.other > op && (!allPlans.get(gate.other).gates.isEmpty() || allPlans.get(gate.other).submitAfter != SubmitAfter.PREVIOUS_SUBMITTED)));
        }

        @Override
        public String toString()
        {
            return Arrays.toString(keys) + (isWrite ? (readsWrites ? "RW" : blind ? "BW" : "W") : "R") + (bank == Bank.NONE ? "" : " " + bank) + (finalAudit ? " final" : "")
                   + (phase == null ? " uncontrolled" : " " + phase + '/' + target + '/' + shape + (stop ? " stop leak " + leak + " recover after " + recoverAfter + " by " + recoverers + ' ' + raceTrigger + ' ' + coordinatorRole + (recoveryShape == RecoveryShape.NONE ? "" : " (" + recoveryShape + ")") : " continue"))
                   + " submit after " + submitAfter + (txnIdOrder == TxnIdOrder.INVERTED ? " (txnId inverted)" : "")
                   + (quorumOverlap == QuorumOverlap.ANY ? "" : " quorum " + quorumOverlap)
                   + (coordinatorOverlap == CoordinatorOverlap.ANY ? "" : " " + coordinatorOverlap)
                   + " coordinator #" + coordinator + (lags ? " lags" : "")
                   + (votes == null ? "" : " votes " + votes) + (gates.isEmpty() ? "" : " gates " + gates);
        }
    }

    /**
     * The votes of a transaction's replicas, resolved once its replicas are known (see {@link #resolve}): a number of
     * dissenting replicas (biased toward 1 or 2, so that replicas outside the transaction's quorum remain unpolluted),
     * chosen from the ordered candidate replicas (by {@code seed}), each voting REJECT, BUMP_FAR or BUMP with the given probabilities
     */
    public static class VoteGenes implements Cloneable
    {
        long seed;
        float countFraction, rejectChance, farChance;

        VoteGenes copy()
        {
            try { return (VoteGenes) clone(); }
            catch (CloneNotSupportedException e) { throw new AssertionError(e); }
        }

        static VoteGenes random(RandomSource random)
        {
            VoteGenes votes = new VoteGenes();
            votes.seed = mixSeed(random.nextLong());
            votes.countFraction = random.nextFloat();
            votes.rejectChance = random.decide(0.2f) ? random.nextFloat() * 0.5f : 0f;
            votes.farChance = random.nextFloat();
            return votes;
        }

        /**
         * @return the vote of each dissenting replica, of the given replicas
         */
        <T> Map<T, Vote> resolve(List<T> replicas)
        {
            RandomSource random = new DefaultRandom(mixSeed(seed));
            int raw = countFraction < 0.45f ? 1 : countFraction < 0.8f ? 2 : 1 + (int) (countFraction * replicas.size());
            int count = Math.min(replicas.size(), raw);
            Map<T, Vote> votes = new LinkedHashMap<>();
            // pick from the front of the candidate list (which starts with the coordinator and avoids a disjoint successor's coordinator);
            // usually include replicas.get(0) (the coordinator, if a replica) so that privileged coordinators are also forced onto the slow path
            int pool = Math.min(replicas.size(), Math.max(count, (replicas.size() + 1) / 2));
            if (random.decide(0.7f))
                votes.put(replicas.get(0), random.decide(rejectChance) ? Vote.REJECT : random.decide(farChance) ? Vote.BUMP_FAR : Vote.BUMP);
            while (votes.size() < count)
            {
                T replica = replicas.get(random.nextInt(pool));
                if (votes.containsKey(replica)) continue;
                votes.put(replica, random.decide(rejectChance) ? Vote.REJECT : random.decide(farChance) ? Vote.BUMP_FAR : Vote.BUMP);
            }
            return votes;
        }

        /** the roles a dissenting vote may be placed at, relative to the run (see {@link #resolveByRole}) */
        public enum Role { OWN_COORDINATOR, OTHER_COORDINATOR, ELECTOR, NON_ELECTOR, ANY }

        /**
         * @return true if, with the given chance, the votes are placed by role (decided from the seed alone, so that
         *         nothing else is drawn differently)
         */
        boolean byRole(float chance)
        {
            return chance > 0 && new DefaultRandom(mixSeed(seed ^ 0x5017E5L)).decide(chance);
        }

        /**
         * Place the dissenting votes by role relative to the run, as relational selectors place quorums: as many as
         * {@link #resolve} would, each at a replica of a role drawn uniformly from those with a replica not yet voting
         * (its own coordinator, another transaction's coordinator, a fast path elector, a non-elector, or any), voting
         * REJECT, BUMP_FAR or BUMP with the same probabilities. Contrast found the generator rarely composes the vote
         * placements known faults need (e.g. BUMP_FAR at a non-elector; BUMP at the other transaction's coordinator).
         */
        <T> Map<T, Vote> resolveByRole(List<T> replicas, java.util.function.Function<Role, List<T>> ofRole)
        {
            RandomSource random = new DefaultRandom(mixSeed(seed ^ 0x501E5L));
            int raw = countFraction < 0.45f ? 1 : countFraction < 0.8f ? 2 : 1 + (int) (countFraction * replicas.size());
            int count = Math.min(replicas.size(), raw);
            Map<T, Vote> votes = new LinkedHashMap<>();
            while (votes.size() < count)
            {
                List<List<T>> options = new ArrayList<>();
                for (Role role : Role.values())
                {
                    List<T> free = new ArrayList<>();
                    for (T t : ofRole.apply(role))
                        if (!votes.containsKey(t)) free.add(t);
                    if (!free.isEmpty()) options.add(free);
                }
                if (options.isEmpty()) break;
                List<T> pick = options.get(random.nextInt(options.size()));
                votes.put(pick.get(random.nextInt(pick.size())), random.decide(rejectChance) ? Vote.REJECT : random.decide(farChance) ? Vote.BUMP_FAR : Vote.BUMP);
            }
            return votes;
        }

        @Override
        public String toString()
        {
            return String.format("{seed=%d,count=%.2f,reject=%.2f,far=%.2f}", seed, countFraction, rejectChance, farChance);
        }
    }

    /** the options the genome was generated with (which must not be modified once in use) */
    final ScenarioOptions options;
    long baseSeed, directorSeed;
    int keyCount;
    List<PlanGenes> plans = new ArrayList<>();
    /** indices (modulo the number of nodes) of lagging replicas; truncated to the maximum tolerable failures */
    int[] lagging = new int[0];
    /** whether this run permits competing recoveries (rather than a single active recovery at a time) */
    boolean competingRecoveries;
    /** if non-null, the run changes topology once (see {@link EpochChanges}) */
    @Nullable EpochChanges.Genes epochChange;
    TreeMap<Long, Long> flips = new TreeMap<>();
    /**
     * for the schedule director, the calls from which the rest of the run is redrawn, with their seeds (see
     * {@link accord.test.impl.directed.schedule.ScheduleDirector#redraw}), in order: so that a run returns exactly to
     * the state its parent reached at a call, and continues differently ({@link GoExplore})
     */
    TreeMap<Long, Long> redraws = new TreeMap<>();
    /** for the schedule director, the explicit schedule once mutated; if null, it is drawn from {@code directorSeed} */
    @Nullable Schedule schedule;
    String lineage;

    private Genome(ScenarioOptions options)
    {
        this.options = options;
    }

    Genome copy(String lineage)
    {
        Genome copy = new Genome(options);
        copy.baseSeed = baseSeed;
        copy.directorSeed = directorSeed;
        copy.keyCount = keyCount;
        for (PlanGenes plan : plans) copy.plans.add(plan.copy());
        copy.lagging = lagging.clone();
        copy.competingRecoveries = competingRecoveries;
        copy.epochChange = epochChange == null ? null : epochChange.copy();
        copy.flips = new TreeMap<>(flips);
        copy.redraws = new TreeMap<>(redraws);
        copy.schedule = schedule == null ? null : schedule.copy();
        copy.lineage = lineage;
        return copy;
    }

    /**
     * @return the schedule the schedule director runs (a copy): the explicit schedule, if mutated, else as drawn from
     *         {@code directorSeed}
     */
    public Schedule schedule()
    {
        if (schedule != null)
            return schedule.copy();
        return Schedule.random(new DefaultRandom(mixSeed(directorSeed)), plans.size(), options.scheduleOptions());
    }

    /** make the schedule explicit (drawn from {@code directorSeed}, as {@link #schedule} draws it), so that it may be mutated */
    private Schedule materialise()
    {
        if (schedule == null)
            schedule = schedule();
        return schedule;
    }

    @Nullable Flips flips()
    {
        return flips.isEmpty() ? null : new Flips(flips);
    }

    /**
     * Generate a random genome, restricted by {@code options}
     */
    static Genome random(long seed, ScenarioOptions options)
    {
        RandomSource random = new DefaultRandom(mixSeed(seed));
        Genome genome = new Genome(options);
        genome.lineage = Long.toString(seed);
        genome.baseSeed = mixSeed(random.nextLong());
        genome.directorSeed = mixSeed(random.nextLong());
        // (a range of key counts is drawn from a stream of its own, so that the genome's other draws are as at a fixed count)
        genome.keyCount = options.keys > 0 ? options.drawKeys(new DefaultRandom(mixSeed(seed ^ 0x4E15C0DEL))) : 2 + random.nextInt(4);
        // (the bank workload needs 2 accounts or more)
        if (options.bank != null) genome.keyCount = Math.max(2, genome.keyCount);
        int operations = options.drawOperations(random);

        float stopChance = 0.2f + random.nextFloat() * 0.4f;
        float controlChance = random.nextFloat();
        float shareKeyChance = random.nextFloat();
        int[] prevKeys = null;
        for (int op = 0 ; op < operations ; ++op)
        {
            PlanGenes plan = randomPlan(random, options, op, genome.keyCount, prevKeys, stopChance, controlChance, shareKeyChance);
            prevKeys = plan.keys;
            genome.plans.add(plan);
        }
        for (PlanGenes plan : genome.plans)
        {
            if (options.gateChance > 0 && genome.plans.size() > 1 && random.decide(options.gateChance))
                plan.gates.add(randomGate(random, genome.plans.indexOf(plan), genome.plans.size()));
        }
        for (int op = 0 ; op < genome.plans.size() ; ++op)
            genome.plans.get(op).normalise(op, genome.plans, genome.options, false);
        genome.lagging = randomLagging(random);
        for (PlanGenes plan : genome.plans)
            plan.lags = genome.lagging.length > 0 && random.nextBoolean();
        genome.ensureConflicts(random);
        genome.competingRecoveries = !options.singleRecovery || (options.competingRecoveryChance > 0 && random.decide(options.competingRecoveryChance));
        if (genome.competingRecoveries)
        {
            List<PlanGenes> stopped = new ArrayList<>();
            for (PlanGenes plan : genome.plans)
            {
                if (plan.stop)
                {
                    stopped.add(plan);
                    plan.recoverers = random.decide(0.75f) ? 2 : 1;
                }
            }
            if (!stopped.isEmpty() && stopped.stream().noneMatch(p -> p.recoverers > 1))
                random.pick(stopped).recoverers = 2;
            for (int op = 0 ; op < genome.plans.size() ; ++op)
                genome.plans.get(op).normalise(op, genome.plans, genome.options, true);
        }
        // drawn last, so that without recovery gates every genome is as it was before them
        if (options.recoveryGateChance > 0 && genome.plans.size() > 1)
        {
            for (int op = 0 ; op < genome.plans.size() ; ++op)
            {
                if (random.decide(options.recoveryGateChance))
                    genome.plans.get(op).gates.add(randomRecoveryGate(random, op, genome.plans.size()));
            }
            for (int op = 0 ; op < genome.plans.size() ; ++op)
                genome.plans.get(op).normalise(op, genome.plans, genome.options, genome.competingRecoveries);
        }
        // drawn last, so that without them every genome is as it was before them
        if (options.recoveryCoordinatorChance > 0)
        {
            for (PlanGenes plan : genome.plans)
            {
                if (random.decide(options.recoveryCoordinatorChance))
                    plan.otherCoordinator = random.pick(Plan.OtherCoordinator.INCLUDE, Plan.OtherCoordinator.AVOID);
            }
        }
        // drawn last, so that without epoch changes every genome is as it was before them
        if (options.epochChangeChance > 0 && random.decide(options.epochChangeChance))
        {
            genome.epochChange = EpochChanges.Genes.random(random, genome.plans.size(), options);
            genome.epochChange.normalise(genome.plans);
        }
        if (options.blindWrites != null)
            drawBlindWrites(seed, options, genome.plans);
        if (options.bank != null)
            drawBank(seed, options, genome);
        return genome;
    }

    /** a transaction's role in the bank workload (Track R Part F; see {@link BankOracle}) */
    public enum Bank
    {
        /** a list operation (the list workload's own) */
        NONE,
        /** a write of 2 or more accounts whose deltas sum to zero: blind (appended at apply) or read-modify-write */
        TRANSFER,
        /** a read-only transaction of every account, whose balances must sum to the initial total */
        AUDIT
    }

    /**
     * -bank (Track R Part F): the genome's shares of bank operations, of audits among them and of blind transfers among
     * the transfers, from the options' laws; then each transaction a bank operation with the first share. A transfer
     * writes 2..min(transferKeys, keys) distinct accounts; an audit reads every account. Drawn last, from a stream of
     * their own (seeded by the genome's seed), so that without the option every genome is as it was; the existing
     * genes of a bank operation (phase, recovery, votes, ...) are kept, only its keys and kind are redrawn.
     */
    static void drawBank(long seed, ScenarioOptions options, Genome genome)
    {
        RandomSource random = new DefaultRandom(mixSeed(seed ^ 0xBA4CBA4CL));
        float share = fromLaw(options.bank, random.nextFloat());
        float audits = fromLaw(options.bankAudits, random.nextFloat());
        float blindShare = fromLaw(options.bankBlind, random.nextFloat());
        int accounts = genome.keyCount;
        if (accounts < 2) return; // (one account: no transfer is possible; the caller ensures 2 or more)
        PlanGenes firstBank = null;
        boolean anyTransfer = false;
        for (PlanGenes plan : genome.plans)
        {
            if (!random.decide(share)) continue;
            if (firstBank == null) firstBank = plan;
            if (random.decide(audits)) toAudit(plan, accounts);
            else { toTransfer(plan, random, options, accounts, blindShare); anyTransfer = true; }
        }
        // audits alone (or with list reads alone) do not conflict with one another: make the first bank operation a transfer
        if (firstBank != null && !anyTransfer)
            toTransfer(firstBank, random, options, accounts, blindShare);
        genome.ensureConflicts(random);
        if (options.bankFinalAudit)
        {
            // uncontrolled (no stop, no phase), no votes or gates: a plain read of every account once the others are done
            int op = genome.plans.size();
            PlanGenes last = randomPlan(random, options, op, accounts, op == 0 ? null : genome.plans.get(op - 1).keys, 0f, 0f, 0f);
            toAudit(last, accounts);
            last.finalAudit = true;
            last.votes = null;
            last.submitAfter = SubmitAfter.PREVIOUS_SUBMITTED;
            genome.plans.add(last);
        }
        for (int op = 0 ; op < genome.plans.size() ; ++op)
            genome.plans.get(op).normalise(op, genome.plans, genome.options, genome.competingRecoveries);
        if (genome.epochChange != null)
            genome.epochChange.normalise(genome.plans);
    }

    private static void toAudit(PlanGenes plan, int accounts)
    {
        plan.bank = Bank.AUDIT;
        plan.keys = new int[accounts];
        for (int k = 0 ; k < accounts ; ++k) plan.keys[k] = k;
        plan.isWrite = plan.readsWrites = plan.blind = false;
    }

    private static void toTransfer(PlanGenes plan, RandomSource random, ScenarioOptions options, int accounts, float blindShare)
    {
        plan.bank = Bank.TRANSFER;
        int count = 2 + random.nextInt(Math.max(1, Math.min(options.transferKeys, accounts) - 1));
        int[] all = new int[accounts];
        for (int k = 0 ; k < accounts ; ++k) all[k] = k;
        for (int i = 0 ; i < count ; ++i)
        {
            int j = i + random.nextInt(accounts - i);
            int t = all[i]; all[i] = all[j]; all[j] = t;
        }
        plan.keys = Arrays.copyOf(all, count);
        Arrays.sort(plan.keys);
        plan.isWrite = true;
        plan.blind = random.decide(blindShare);
        // a read-modify-write transfer reads both accounts; it returns them to the client as the list workload's writes do (3 in 4)
        plan.readsWrites = !plan.blind && random.decide(0.75f);
    }

    /**
     * -blind-writes (Track A R52): the genome's share of blind writes from the option's law, then each write blind with
     * that chance; from a stream of their own (seeded by the genome's seed), so that nothing else in the genome changes
     */
    static void drawBlindWrites(long seed, ScenarioOptions options, List<PlanGenes> plans)
    {
        RandomSource random = new DefaultRandom(mixSeed(seed ^ 0xB11D3B11DL));
        float share = fromLaw(options.blindWrites, random.nextFloat());
        for (PlanGenes plan : plans)
        {
            boolean blind = random.decide(share);
            if (plan.isWrite && blind) { plan.blind = true; plan.readsWrites = false; }
        }
    }

    /** a value from a law {@code v}, {@code lo/hi} (uniform) or {@code lo/mode/hi} (triangular), at quantile {@code u} */
    static float fromLaw(float[] law, float u)
    {
        switch (law.length)
        {
            case 1: return law[0];
            case 2: return law[0] + u * (law[1] - law[0]);
            default:
            {
                double lo = law[0], mode = law[1], hi = law[2], c = hi <= lo ? 0 : (mode - lo) / (hi - lo);
                double x = u < c ? Math.sqrt(u * c) : 1 - Math.sqrt((1 - u) * (1 - c));
                return (float) (lo + x * (hi - lo));
            }
        }
    }

    /**
     * Reads do not conflict with reads, so ensure every key shared by multiple plans is written by at least one of them
     */
    void ensureConflicts(RandomSource random)
    {
        for (int key = 0 ; key < keyCount ; ++key)
        {
            List<PlanGenes> touching = new ArrayList<>();
            boolean written = false;
            for (PlanGenes plan : plans)
            {
                for (int k : plan.keys)
                {
                    if (k != key) continue;
                    touching.add(plan);
                    written |= plan.isWrite;
                }
            }
            if (!written && touching.size() > 1)
            {
                PlanGenes plan = random.pick(touching);
                plan.isWrite = true;
                plan.readsWrites = random.decide(0.75f);
            }
        }
    }

    private static PlanGenes randomPlan(RandomSource random, ScenarioOptions options, int op, int keyCount, @Nullable int[] prevKeys, float stopChance, float controlChance, float shareKeyChance)
    {
        PlanGenes plan = new PlanGenes();
        plan.keys = pickKeys(random, keyCount, options.txnKeys, prevKeys, shareKeyChance);
        plan.isWrite = random.nextBoolean();
        plan.readsWrites = plan.isWrite && random.decide(0.75f);
        plan.stop = random.decide(stopChance);
        plan.phase = plan.stop || random.decide(controlChance) ? random.pick(Phase.PRE_ACCEPT, Phase.ACCEPT, Phase.COMMIT) : null;
        plan.target = random.pick(Target.values());
        plan.shape = !plan.stop ? Shape.MINIMAL : random.pick(Shape.values());
        plan.recoverAfter = random.nextInt(2);
        plan.submitAfter = op == 0 ? SubmitAfter.PREVIOUS_SUBMITTED : random.pick(SubmitAfter.values());
        plan.leak = plan.stop && plan.shape == Shape.MINIMAL ? random.nextInt(3) : 0;
        plan.recoveryShape = plan.stop ? random.pick(RecoveryShape.values()) : RecoveryShape.NONE;
        // note: normalise caps recoverers at 2, so 3 is never used; but the draws must remain, as the genomes of existing
        // seeds depend on the random stream (and they are redrawn by Genome.random for competing recoveries anyway)
        plan.recoverers = !plan.stop ? 0 : options.singleRecovery || random.decide(0.4f) ? 1 : random.decide(0.7f) ? 2 : 3;
        plan.raceTrigger = random.pick(RaceTrigger.values());
        plan.coordinatorRole = random.pick(CoordinatorRole.values());
        plan.coordinator = random.nextInt(1 << 16);
        if (op > 0)
        {
            plan.quorumOverlap = random.pick(QuorumOverlap.values());
            plan.coordinatorOverlap = random.pick(CoordinatorOverlap.values());
            plan.txnIdOrder = random.decide(0.3f) ? TxnIdOrder.INVERTED : TxnIdOrder.INCREASING;
        }
        plan.votes = options.voteChance > 0 && random.decide(options.voteChance) ? VoteGenes.random(random) : null;
        return plan;
    }

    private static Gate randomGate(RandomSource random, int op, int planCount)
    {
        int other = random.nextInt(planCount - 1);
        if (other >= op) ++other;
        return new Gate(random.pick(Phase.PRE_ACCEPT, Phase.ACCEPT, Phase.COMMIT), other, random.pick(GateEvent.ORIGINAL));
    }

    /**
     * @return a gate on another plan's recovery progress: holding one of this plan's coordinator phases, or the start
     *         of its first or competing recovery
     */
    private static Gate randomRecoveryGate(RandomSource random, int op, int planCount)
    {
        int other = random.nextInt(planCount - 1);
        if (other >= op) ++other;
        GateEvent event = random.pick(GateEvent.RECOVERY_GATES);
        switch (random.nextInt(5))
        {
            default: throw new AssertionError();
            case 0: return new Gate(Phase.PRE_ACCEPT, other, event);
            case 1: return new Gate(Phase.ACCEPT, other, event);
            case 2: return new Gate(Phase.COMMIT, other, event);
            case 3: return new Gate(Phase.BEGIN_RECOVERY, other, event, false);
            case 4: return new Gate(Phase.BEGIN_RECOVERY, other, event, true);
        }
    }

    private static int[] randomLagging(RandomSource random)
    {
        if (random.decide(0.3f))
            return new int[0];
        int[] lagging = new int[1 + random.nextInt(3)];
        for (int i = 0 ; i < lagging.length ; ++i)
            lagging[i] = random.nextInt(1 << 16);
        return lagging;
    }

    /** 1..min(txnKeys, keyCount) distinct keys (ScenarioOptions#txnKeys; 2 by default, the historical cap) */
    private static int[] pickKeys(RandomSource random, int keyCount, int txnKeys, @Nullable int[] prevKeys, float shareKeyChance)
    {
        TreeSet<Integer> keys = new TreeSet<>();
        if (prevKeys != null && random.decide(shareKeyChance))
            keys.add(prevKeys[random.nextInt(prevKeys.length)]);
        int count = 1 + random.nextInt(Math.min(txnKeys, keyCount));
        while (keys.size() < count)
            keys.add(random.nextInt(keyCount));
        return keys.stream().mapToInt(Integer::intValue).toArray();
    }

    /**
     * Apply one or more structural mutations, chosen by the given seed
     */
    Genome mutate(long seed)
    {
        Genome genome = copy(lineage + "/m" + seed);
        // note: we must mix derived seeds (see RandomSource#mixSeed), as java.util.Random instances seeded with
        // consecutive outputs of another produce correlated outputs, making some combinations of choices systematically rare
        RandomSource random = new DefaultRandom(mixSeed(seed));
        int count = 1 + (random.decide(0.3f) ? random.nextInt(3) : 0);
        for (int i = 0 ; i < count ; ++i)
            genome.mutateOnce(random);
        for (int op = 0 ; op < genome.plans.size() ; ++op)
            genome.plans.get(op).normalise(op, genome.plans, genome.options, genome.competingRecoveries);
        genome.ensureConflicts(random);
        if (genome.epochChange != null)
            genome.epochChange.normalise(genome.plans);
        // flips are positional, and so unlikely to be meaningful once the structure has changed
        genome.flips.clear();
        genome.redraws.clear();
        // an explicit schedule is redrawn with the director seed, and otherwise follows the number of transactions
        if (genome.schedule != null)
        {
            if (genome.directorSeed != directorSeed) genome.schedule = null;
            else Mutations.resize(genome.schedule, genome.plans.size(), random, genome.schedule.options(options.scheduleOptions()));
        }
        return genome;
    }

    /**
     * @return this genome, with the schedule of the file (see {@link Schedule#parse})
     */
    Genome withSchedule(String path)
    {
        if (path.indexOf('{') >= 0 || path.indexOf('}') >= 0)
            throw new IllegalArgumentException("Invalid schedule path: " + path);
        Genome genome = copy(lineage + "/S{" + path + '}');
        try { genome.schedule = Schedule.parse(new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(path)))); }
        catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
        Mutations.resize(genome.schedule, genome.plans.size(), new DefaultRandom(mixSeed(directorSeed)), genome.schedule.options(options.scheduleOptions()));
        genome.flips.clear();
        genome.redraws.clear();
        return genome;
    }

    /** under {@link Schedule.ElectorateEdit#READ}: the schedule's electorate entries the genome's run reads (for the ELECTORATE mutation) */
    static void electorateEntriesRead(Genome genome, Schedule schedule, Schedule.Options options)
    {
        if (options.electorateEdit == Schedule.ElectorateEdit.READ && schedule.electorates != null)
            schedule.electorateEntriesRead = DirectedBurn.electorateEntriesRead(genome, schedule.electorates.length);
    }

    /**
     * Apply one or more mutations of the schedule (see {@link Mutations}), chosen by the given seed
     */
    Genome mutateSchedule(long seed)
    {
        Genome genome = copy(lineage + "/s" + seed);
        RandomSource random = new DefaultRandom(mixSeed(seed));
        Schedule schedule = genome.materialise();
        Schedule.Options scheduleOptions = schedule.options(options.scheduleOptions());
        electorateEntriesRead(genome, schedule, scheduleOptions);
        Mutations.mutate(schedule, random, genome.plans.size(), scheduleOptions);
        genome.flips.clear();
        genome.redraws.clear();
        return genome;
    }

    /**
     * Apply one or more mutations of the configuration that the schedule director uses (the topology, and each
     * transaction's keys, kind, coordinator, votes and TxnId order), keeping the schedule (resized if a
     * transaction is added or removed); chosen by the given seed
     */
    Genome mutateConfiguration(long seed)
    {
        Genome genome = copy(lineage + "/c" + seed);
        RandomSource random = new DefaultRandom(mixSeed(seed));
        // (explicit, so that the schedule is kept rather than redrawn for a different number of transactions)
        genome.materialise();
        int count = 1 + (random.decide(0.3f) ? random.nextInt(2) : 0);
        for (int i = 0 ; i < count ; ++i)
            genome.mutateConfigurationOnce(random);
        for (int op = 0 ; op < genome.plans.size() ; ++op)
            genome.plans.get(op).normalise(op, genome.plans, genome.options, genome.competingRecoveries);
        genome.ensureConflicts(random);
        Mutations.resize(genome.schedule, genome.plans.size(), random, genome.schedule.options(options.scheduleOptions()));
        genome.flips.clear();
        genome.redraws.clear();
        return genome;
    }

    private void mutateConfigurationOnce(RandomSource random)
    {
        int kind = random.nextInt(10);
        if (kind == 0) { baseSeed = mixSeed(random.nextLong()); return; }
        if (kind == 1)
        {
            // add or remove the last transaction (so that the others keep their indices, and so their schedule)
            int min = options.maxOps > 0 ? options.minOps : 1, max = options.maxOps > 0 ? options.maxOps : 16;
            boolean add = plans.size() < max && (plans.size() <= min || random.nextBoolean());
            if (add) plans.add(randomPlan(random, options, plans.size(), keyCount, plans.isEmpty() ? null : plans.get(plans.size() - 1).keys, random.nextFloat(), random.nextFloat(), random.nextFloat()));
            else if (plans.size() > min) plans.remove(plans.size() - 1);
            return;
        }
        PlanGenes plan = random.pick(plans);
        int op = plans.indexOf(plan);
        switch (kind)
        {
            default: throw new AssertionError();
            case 2: plan.isWrite = !plan.isWrite; plan.readsWrites = plan.isWrite && random.decide(0.75f); break;
            case 3: plan.keys = pickKeys(random, keyCount, options.txnKeys, op == 0 ? null : plans.get(op - 1).keys, random.nextFloat()); break;
            case 4: plan.coordinator = random.nextInt(1 << 16); break;
            case 5: plan.votes = random.decide(0.25f) ? null : VoteGenes.random(random); break;
            case 6:
                if (plan.votes == null) { plan.votes = VoteGenes.random(random); break; }
                if (random.nextBoolean()) plan.votes.seed = random.nextLong();
                else plan.votes.countFraction = random.nextFloat();
                break;
            case 7: plan.txnIdOrder = plan.txnIdOrder == TxnIdOrder.INCREASING ? TxnIdOrder.INVERTED : TxnIdOrder.INCREASING; break;
            case 8: plan.quorumOverlap = random.pick(QuorumOverlap.values()); break;
            case 9: plan.coordinatorOverlap = random.pick(CoordinatorOverlap.values()); break;
        }
    }

    /**
     * A child of this genome and another of the same options, chosen by the given seed: usually this genome's
     * configuration, sometimes each transaction's (and the topology's) from either; and a crossover of the two
     * schedules (see {@link Mutations#crossover})
     */
    Genome crossover(Genome other, long seed)
    {
        if (other.keyCount != keyCount)
            throw new IllegalArgumentException("Cannot cross genomes with different keys: " + lineage + " and " + other.lineage);
        Genome genome = copy(lineage + "/x" + seed + '(' + other.lineage + ')');
        RandomSource random = new DefaultRandom(mixSeed(seed));
        if (random.decide(0.3f))
        {
            if (random.nextBoolean()) genome.baseSeed = other.baseSeed;
            for (int op = 0 ; op < Math.min(plans.size(), other.plans.size()) ; ++op)
                if (random.nextBoolean()) genome.plans.set(op, other.plans.get(op).copy());
            for (int op = 0 ; op < genome.plans.size() ; ++op)
                genome.plans.get(op).normalise(op, genome.plans, genome.options, genome.competingRecoveries);
            genome.ensureConflicts(random);
        }
        Schedule schedule = genome.materialise();
        genome.schedule = Mutations.crossover(schedule, other.schedule(), random, genome.plans.size(), schedule.options(options.scheduleOptions()));
        genome.flips.clear();
        genome.redraws.clear();
        return genome;
    }

    private void mutateOnce(RandomSource random)
    {
        // (drawn only with recovery coordinator genes enabled, so that otherwise mutations are as they were before them)
        if (options.recoveryCoordinatorChance > 0 && random.decide(0.05f) && !plans.isEmpty())
        {
            plans.get(random.nextInt(plans.size())).otherCoordinator = random.pick(Plan.OtherCoordinator.values());
            return;
        }
        // (drawn only with epoch changes enabled, so that otherwise mutations are as they were before them)
        if (options.epochChangeChance > 0 && random.decide(0.1f))
        {
            if (epochChange == null) epochChange = EpochChanges.Genes.random(random, plans.size(), options);
            else if (random.decide(0.2f)) epochChange = null;
            else epochChange.mutate(random, plans.size(), options);
            return;
        }
        int kind = random.nextInt(20);
        if (kind == 0) { baseSeed = mixSeed(random.nextLong()); return; }
        if (kind == 1) { directorSeed = mixSeed(random.nextLong()); return; }
        if (kind == 2) { lagging = randomLagging(random); return; }
        if (kind == 3)
        {
            // add or remove a plan, within the permitted range
            int min = options.maxOps > 0 ? options.minOps : 1, max = options.maxOps > 0 ? options.maxOps : 16;
            boolean add = plans.size() < max && (plans.size() <= min || random.nextBoolean());
            if (add) plans.add(randomPlan(random, options, plans.size(), keyCount, plans.isEmpty() ? null : plans.get(plans.size() - 1).keys, random.nextFloat(), random.nextFloat(), random.nextFloat()));
            else if (plans.size() > min) plans.remove(random.nextInt(plans.size()));
            return;
        }
        if (kind == 4 && plans.size() > 1)
        {
            // swap the order of two plans (i.e. which is submitted first)
            int a = random.nextInt(plans.size()), b = random.nextInt(plans.size());
            PlanGenes tmp = plans.get(a); plans.set(a, plans.get(b)); plans.set(b, tmp);
            return;
        }

        PlanGenes plan = random.pick(plans);
        int op = plans.indexOf(plan);
        switch (random.nextInt(19))
        {
            default: throw new AssertionError();
            case 0: plan.isWrite = !plan.isWrite; plan.readsWrites = plan.isWrite && random.decide(0.75f); break;
            case 1: plan.phase = random.decide(0.2f) ? null : random.pick(Phase.PRE_ACCEPT, Phase.ACCEPT, Phase.COMMIT); if (plan.phase == null) plan.stop = false; break;
            case 2: plan.target = random.pick(Target.values()); break;
            case 3: plan.shape = random.pick(Shape.values()); if (plan.shape != Shape.MINIMAL) plan.stop = true; break;
            case 4: plan.stop = !plan.stop; break;
            case 5: plan.recoverAfter = random.nextInt(2); break;
            case 6: plan.submitAfter = random.pick(SubmitAfter.values()); break;
            case 7: plan.leak = random.nextInt(3); break;
            case 8: plan.recoveryShape = random.pick(RecoveryShape.values()); break;
            case 9:
                if (!options.singleRecovery || options.competingRecoveryChance > 0)
                {
                    plan.recoverers = plan.recoverers > 1 ? 1 : 2;
                    if (plan.recoverers > 1) competingRecoveries = true;
                }
                break;
            case 10: plan.raceTrigger = random.pick(RaceTrigger.values()); plan.coordinatorRole = random.pick(CoordinatorRole.values()); break;
            case 11: plan.coordinator = random.nextInt(1 << 16); break;
            case 12: plan.lags = !plan.lags; break;
            case 13: plan.votes = random.decide(0.25f) ? null : VoteGenes.random(random); break;
            case 14:
                // change which replicas dissent (or how many), but not how
                if (plan.votes == null) { plan.votes = VoteGenes.random(random); break; }
                if (random.nextBoolean()) plan.votes.seed = random.nextLong();
                else plan.votes.countFraction = random.nextFloat();
                break;
            case 15:
                if (plans.size() < 2) break;
                if (!plan.gates.isEmpty() && random.nextBoolean()) plan.gates.remove(random.nextInt(plan.gates.size()));
                else if (options.recoveryGateChance > 0 && random.decide(options.recoveryGateChance)) plan.gates.add(randomRecoveryGate(random, op, plans.size()));
                else plan.gates.add(randomGate(random, op, plans.size()));
                break;
            case 16: plan.quorumOverlap = random.pick(QuorumOverlap.values()); break;
            case 17: plan.coordinatorOverlap = random.pick(CoordinatorOverlap.values()); break;
            case 18: plan.txnIdOrder = plan.txnIdOrder == TxnIdOrder.INCREASING ? TxnIdOrder.INVERTED : TxnIdOrder.INCREASING; break;
        }
    }

    /**
     * Override the decision at {@code call} (see {@link Flips})
     */
    Genome flip(long call, long seed)
    {
        Genome genome = copy(lineage + "/f" + call + ':' + seed);
        genome.flips.put(call, seed);
        return genome;
    }

    /**
     * For the schedule director: replay this genome's run up to {@code call}, and redraw the rest from it with
     * {@code seed} (any redraws of this genome from {@code call} on no longer apply, as the run diverges at it)
     */
    Genome redraw(long call, long seed)
    {
        Genome genome = copy(lineage + "/r" + call + ':' + seed);
        genome.redraws.tailMap(call, true).clear();
        genome.redraws.put(call, seed);
        return genome;
    }

    /**
     * Override the decisions of each of {@code flips}
     */
    Genome flip(Flips flips)
    {
        Genome genome = this;
        for (Map.Entry<Long, Long> flip : flips.flips.entrySet())
            genome = genome.flip(flip.getKey(), flip.getValue());
        return genome;
    }

    /**
     * Reconstruct a genome from its lineage
     */
    static Genome parse(String lineage, ScenarioOptions options)
    {
        List<String> parts = split(lineage);
        Genome genome = random(Long.parseLong(parts.get(0)), options);
        for (int i = 1 ; i < parts.size() ; ++i)
        {
            String part = parts.get(i);
            switch (part.charAt(0))
            {
                default: throw new IllegalArgumentException("Invalid lineage: " + lineage);
                case 'm': genome = genome.mutate(Long.parseLong(part.substring(1))); break;
                case 's': genome = genome.mutateSchedule(Long.parseLong(part.substring(1))); break;
                case 'c': genome = genome.mutateConfiguration(Long.parseLong(part.substring(1))); break;
                case 'a': throw new IllegalArgumentException("antithetic mirrors (lineage step a): " + accord.test.impl.directed.schedule.Schedule.RETIRED + ": " + lineage);
                case 'S':
                {
                    if (part.length() < 3 || part.charAt(1) != '{' || !part.endsWith("}")) throw new IllegalArgumentException("Invalid lineage: " + lineage);
                    genome = genome.withSchedule(part.substring(2, part.length() - 1));
                    break;
                }
                case 'x':
                {
                    int open = part.indexOf('(');
                    if (open < 0 || !part.endsWith(")")) throw new IllegalArgumentException("Invalid lineage: " + lineage);
                    Genome other = parse(part.substring(open + 1, part.length() - 1), options);
                    genome = genome.crossover(other, Long.parseLong(part.substring(1, open)));
                    break;
                }
                case 'f':
                {
                    String[] flip = part.substring(1).split(":");
                    genome = genome.flip(Long.parseLong(flip[0]), Long.parseLong(flip[1]));
                    break;
                }
                case 'r':
                {
                    String[] redraw = part.substring(1).split(":");
                    genome = genome.redraw(Long.parseLong(redraw[0]), Long.parseLong(redraw[1]));
                    break;
                }
            }
        }
        return genome;
    }

    /**
     * @return the parts of a lineage: separated by '/', except within the parentheses of a crossover's nested lineage
     *         and the braces of a schedule's path
     */
    private static List<String> split(String lineage)
    {
        List<String> parts = new ArrayList<>();
        int depth = 0, from = 0;
        boolean inPath = false;
        for (int i = 0 ; i < lineage.length() ; ++i)
        {
            char c = lineage.charAt(i);
            if (inPath) { if (c == '}') inPath = false; }
            else if (c == '{') inPath = true;
            else if (c == '(') ++depth;
            else if (c == ')') --depth;
            else if (c == '/' && depth == 0)
            {
                parts.add(lineage.substring(from, i));
                from = i + 1;
            }
        }
        if (depth != 0) throw new IllegalArgumentException("Invalid lineage (unbalanced parentheses): " + lineage);
        parts.add(lineage.substring(from));
        return parts;
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder(lineage).append(": base ").append(baseSeed).append(", director ").append(directorSeed)
                                                     .append(", keys ").append(keyCount).append(", lagging ").append(Arrays.toString(lagging))
                                                     .append(competingRecoveries ? ", competing recoveries" : "")
                                                     .append(epochChange == null ? "" : ", epoch change " + epochChange);
        for (int i = 0 ; i < plans.size() ; ++i)
            sb.append("\n\top").append(i).append(' ').append(plans.get(i));
        if (!flips.isEmpty()) sb.append("\n\tflips ").append(flips);
        if (!redraws.isEmpty()) sb.append("\n\tredraws ").append(redraws);
        return sb.toString();
    }
}
