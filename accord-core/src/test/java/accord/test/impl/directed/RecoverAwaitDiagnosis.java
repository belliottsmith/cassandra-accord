package accord.test.impl.directed;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import accord.burn.BurnTestBase;
import accord.test.impl.directed.schedule.Levels;
import accord.test.impl.directed.schedule.Meta;
import accord.test.impl.directed.schedule.Roles;
import accord.test.impl.directed.schedule.Schedule;
import accord.test.impl.directed.schedule.Schedule.Fate;
import accord.test.impl.directed.schedule.Schedule.FaultGenes;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;
import accord.test.impl.directed.schedule.Schedule.LocalTimeoutGenes;
import accord.test.impl.directed.schedule.Schedule.Mode;
import accord.test.impl.directed.schedule.Schedule.Options;
import accord.test.impl.directed.schedule.Schedule.RecoveryStart;
import accord.test.impl.directed.schedule.Schedule.Replies;
import accord.test.impl.directed.schedule.Schedule.RoundGenes;
import accord.test.impl.directed.schedule.Schedule.Slot;
import accord.test.impl.directed.schedule.Schedule.SourceChoice;
import accord.test.impl.directed.schedule.ScheduleConfig;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.utils.RandomSource.mixSeed;

/**
 * Diagnostic tool for recover-await-committed (Track U):
 * 1. Reconstructs the pre-rebaseline (generation 3 / 4, commit 321472c9) Schedule from a genome's directorSeed,
 *    isolating each re-baselining change (P1 unread RNG draws, O2 mode draw, O8 entry draw, P2 tail, step 6 gaps).
 * 2. Traces detecting runs and measures the step-by-step funnel on generation-5 runs.
 */
public final class RecoverAwaitDiagnosis
{
    static
    {
        BurnTestBase.configure();
    }

    private static final float[] SHAPE_WEIGHTS = { 0.35f, 0.2f, 0.1f, 0.15f, 0.2f };
    private static final float[] GEN4_MODE_WEIGHTS = { 0.15f, 0.2f, 0.2f, 0.4f, 0.05f };
    private static final float[] GEN4_KIND_ACTIVITY = { 0.8f, 0.6f, 0.5f, 0.3f, 1.0f, 0.15f };

    static final class PreFlow
    {
        final FlowGenes flow;
        double start;
        double[] early = new double[4];
        double[] late = new double[4];
        boolean[] hasProbe = new boolean[4];
        double[] probeAt = new double[4];
        boolean[] hasLateReply = new boolean[4];
        double[] lateReplyAt = new double[4];
        double[][] scatterAt = new double[4][];
        double crash;
        boolean maybeRecover;
        RecoveryStart via = RecoveryStart.PREPARE;

        PreFlow(FlowGenes flow)
        {
            this.flow = flow;
        }
    }

    static final class PreFault
    {
        final FaultGenes fault;
        double at;
        double healAt = Double.NaN;

        PreFault(FaultGenes fault)
        {
            this.fault = fault;
        }
    }

    private static <T> T pick(RandomSource random, T[] values, float[] weights)
    {
        float total = 0;
        for (float w : weights) total += w;
        float r = random.nextFloat() * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) return values[i];
        }
        return values[weights.length - 1];
    }

    private static int pickIndexFloats(RandomSource random, float[] weights)
    {
        float total = 0;
        for (float w : weights) total += w;
        float r = random.nextFloat() * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) return i;
        }
        return weights.length - 1;
    }

    private static PreFlow drawPreFlow(RandomSource random, Options options, int op, FlowType type, int index, double after)
    {
        int slotCount = type == FlowType.WAITING ? 0 : 4;
        FlowGenes fg = accord.test.impl.directed.schedule.Families.flow(op, type, index);
        PreFlow pf = new PreFlow(fg);
        double[] chain = new double[1 + slotCount];
        for (int i = 0 ; i < chain.length ; ++i)
            chain[i] = after + random.nextDouble() * (1 - after);
        Arrays.sort(chain);
        pf.start = chain[0];
        for (int i = 0 ; i < slotCount ; ++i)
        {
            pickIndexFloats(random, SHAPE_WEIGHTS); // shape
            random.nextBoolean(); // fastQuorum
            random.nextFloat(); // fraction
            random.nextLong(); // orderSeed
            pick(random, Fate.values(), options.fateWeights); // lateFate
            pf.early[i] = chain[1 + i];
            pf.late[i] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
        }
        return pf;
    }

    private static void crashPreFlow(RandomSource random, PreFlow pf)
    {
        pf.flow.crashAfter = random.nextInt(pf.flow.slots);
        double lo = pf.flow.crashAfter == 0 ? pf.start : pf.early[pf.flow.crashAfter - 1];
        double hi = pf.early[pf.flow.crashAfter];
        pf.crash = lo + random.nextDouble() * (1 - 0) * (hi - lo) / (hi - lo); // exact: lo + random.nextDouble() * (hi - lo)
    }

    private static void crashPreFlowExact(RandomSource random, PreFlow pf)
    {
        pf.flow.crashAfter = random.nextInt(pf.flow.slots);
        double lo = pf.flow.crashAfter == 0 ? pf.start : pf.early[pf.flow.crashAfter - 1];
        double hi = pf.early[pf.flow.crashAfter];
        pf.crash = lo + random.nextDouble() * (hi - lo);
    }

    private static double startBound(List<PreFlow> flows, PreFlow target)
    {
        double lo = 0;
        for (PreFlow other : flows)
        {
            if (other.flow.op != target.flow.op || other == target) continue;
            if (target.flow.type == FlowType.REC && other.flow.type == FlowType.COORD && other.flow.slots == 0)
                lo = Math.max(lo, other.start);
            else if (target.flow.type == FlowType.REC && other.flow.type == FlowType.COORD)
                lo = Math.max(lo, other.early[0]);
            if (target.flow.type == FlowType.REC && other.flow.type == FlowType.REC && other.flow.index < target.flow.index)
                lo = Math.max(lo, other.start);
            if (target.flow.type == FlowType.WAITING && other.flow.type == FlowType.COORD)
                lo = Math.max(lo, other.start);
        }
        return lo;
    }

    private static void drawPositions(PreFlow pf, double after, RandomSource random)
    {
        int n = pf.flow.slots;
        double[] chain = new double[1 + n];
        for (int i = 0 ; i < chain.length ; ++i)
            chain[i] = after + random.nextDouble() * (1 - after);
        Arrays.sort(chain);
        pf.start = chain[0];
        for (int i = 0 ; i < n ; ++i)
        {
            pf.early[i] = chain[1 + i];
            pf.late[i] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
            if (pf.hasLateReply[i]) pf.lateReplyAt[i] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
            if (pf.scatterAt[i] != null)
                for (int k = 0 ; k < pf.scatterAt[i].length ; ++k) pf.scatterAt[i][k] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
            double probeAfter = i == 0 ? pf.start : pf.early[i - 1];
            if (pf.hasProbe[i]) pf.probeAt[i] = probeAfter + random.nextDouble() * (1 - probeAfter);
        }
        if (pf.flow.crashAfter >= 0)
        {
            double lo = pf.flow.crashAfter == 0 ? pf.start : pf.early[pf.flow.crashAfter - 1];
            double hi = pf.early[pf.flow.crashAfter];
            pf.crash = lo + random.nextDouble() * (hi - lo);
        }
    }

    private static void repair(List<PreFlow> flows, List<PreFault> faults, RandomSource random)
    {
        double EPS = 1e-9;
        List<PreFlow> ordered = new ArrayList<>(flows);
        ordered.sort(Comparator.comparingInt((PreFlow f) -> f.flow.type.ordinal()).thenComparingInt(f -> f.flow.index));
        for (PreFlow pf : ordered)
        {
            double bound = startBound(flows, pf);
            int n = pf.flow.slots;
            double[] chain = new double[1 + n];
            chain[0] = pf.start;
            for (int i = 0 ; i < n ; ++i) chain[1 + i] = pf.early[i];
            Arrays.sort(chain);
            double prev = bound;
            for (int i = 0 ; i < chain.length ; ++i)
            {
                chain[i] = Math.max(chain[i], prev + EPS);
                prev = chain[i];
            }
            pf.start = chain[0];
            for (int i = 0 ; i < n ; ++i) pf.early[i] = chain[1 + i];
            for (int i = 0 ; i < n ; ++i)
            {
                pf.late[i] = Math.max(pf.late[i], pf.early[i] + EPS);
                if (pf.hasLateReply[i]) pf.lateReplyAt[i] = Math.max(pf.lateReplyAt[i], pf.early[i] + EPS);
                if (pf.scatterAt[i] != null)
                    for (int k = 0 ; k < pf.scatterAt[i].length ; ++k) pf.scatterAt[i][k] = Math.max(pf.scatterAt[i][k], pf.early[i] + EPS);
                double after = i == 0 ? pf.start : pf.early[i - 1];
                if (pf.hasProbe[i]) pf.probeAt[i] = Math.max(pf.probeAt[i], after + EPS);
            }
            if (pf.flow.crashAfter >= 0)
            {
                double lo = pf.flow.crashAfter == 0 ? pf.start : pf.early[pf.flow.crashAfter - 1];
                double hi = pf.early[pf.flow.crashAfter];
                if (!(pf.crash > lo && pf.crash < hi))
                    pf.crash = lo + random.nextDouble() * (hi - lo);
            }
        }
        for (PreFault f : faults)
        {
            if (!Double.isNaN(f.healAt) && f.healAt <= f.at)
            {
                f.healAt = f.at + random.nextDouble() * (1 - f.at);
                f.fault.heal = f.healAt;
            }
        }
    }

    /**
     * Reconstruct the exact Schedule drawn at 321472c9 (generation 3 or 4).
     */
    public static Schedule reconstructPreRebaseline(long directorSeed, int txnCount, Options baseOptions, int gen, boolean materialiseO2, boolean materialiseO8, boolean keepGapsOff)
    {
        RandomSource random = new DefaultRandom(mixSeed(directorSeed));
        Options options = baseOptions.copy();
        if (gen == 3)
        {
            options.preAcceptCutProfileWeights = null;
            options.coordinatorAnchorProfileChance = 0f;
        }
        if (keepGapsOff)
        {
            options.slowLevelWeights = null;
            options.timeoutDelayWeights = null;
            options.replyFateWeights = null;
        }
        Schedule schedule = new Schedule();
        schedule.crashEndsCoordination = options.crashEndsCoordination;
        schedule.entryWeights = options.entryWeights.clone();

        List<PreFlow> preFlows = new ArrayList<>();
        for (int op = 0 ; op < txnCount ; ++op)
        {
            PreFlow coord = drawPreFlow(random, options, op, FlowType.COORD, 0, 0);
            if (random.decide(options.coordinatorCrashChance))
                crashPreFlowExact(random, coord);
            preFlows.add(coord);
            int recoveries = coord.flow.crashAfter >= 0 ? (random.decide(options.secondRecoveryChance) ? 2 : 1)
                                                        : (random.decide(options.competingRecoveryChance) ? 1 : 0);
            double after = coord.early[0];
            for (int index = 1 ; index <= recoveries ; ++index)
            {
                PreFlow rec = drawPreFlow(random, options, op, FlowType.REC, index, after);
                if (index < recoveries && random.decide(options.firstRecoveryCrashChance))
                    crashPreFlowExact(random, rec);
                preFlows.add(rec);
                after = rec.start;
            }
            if (random.decide(options.waitingChance))
                preFlows.add(drawPreFlow(random, options, op, FlowType.WAITING, 1, coord.start));
        }

        List<PreFault> preFaults = new ArrayList<>();
        if (options.faultChance > 0 && random.decide(options.faultChance))
        {
            int count = 1 + random.nextInt(options.maxFaults);
            for (int i = 0 ; i < count ; ++i)
            {
                FaultGenes fg = new FaultGenes();
                fg.target = pick(random, Roles.FAULT_TARGETS.values(), options.targetWeights);
                fg.index = fg.target == Roles.Role.ANY ? random.nextInt(1 << 16) : random.nextInt(txnCount);
                fg.slot = random.nextInt(Slot.values().length);
                fg.late = random.nextBoolean();
                fg.recipient = random.nextInt(1 << 16);
                fg.recovery = 1 + random.nextInt(2);
                PreFault pf = new PreFault(fg);
                pf.at = random.nextDouble();
                if (random.decide(options.healChance))
                {
                    pf.healAt = pf.at + random.nextDouble() * (1 - pf.at);
                    fg.heal = pf.healAt;
                }
                preFaults.add(pf);
                schedule.faults.add(fg);
            }
        }

        // probes (probeChance = 0.3)
        for (PreFlow pf : preFlows)
        {
            for (int i = 0 ; i < pf.flow.slots ; ++i)
            {
                if (!random.decide(0.3f)) continue;
                if (pf.flow.type == FlowType.REC) random.nextInt(3);
                else random.nextBoolean();
                random.nextInt(1 << 16);
                double after = i == 0 ? pf.start : pf.early[i - 1];
                pf.hasProbe[i] = true;
                pf.probeAt[i] = after + random.nextDouble() * (1 - after);
            }
        }

        // lateReplyChance = 0.3
        for (PreFlow pf : preFlows)
        {
            for (int i = 0 ; i < pf.flow.slots ; ++i)
            {
                if (!random.decide(0.3f)) continue;
                random.nextInt(1 << 16);
                pf.hasLateReply[i] = true;
                pf.lateReplyAt[i] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
            }
        }

        // localTimeoutChance = 0.3
        for (PreFlow pf : preFlows)
        {
            if (pf.flow.type != FlowType.COORD || !random.decide(options.localTimeoutChance)) continue;
            LocalTimeoutGenes timeout = new LocalTimeoutGenes();
            timeout.type = "ExecuteTxn.LocalExecute";
            pf.flow.localTimeouts = new ArrayList<>(List.of(timeout));
        }

        // crossRecoveryChance = 1.0
        if (txnCount > 1 && random.decide(options.crossRecoveryChance))
        {
            boolean common = random.decide(0.5f);
            double latest = 0;
            for (int op = 0 ; op < txnCount ; ++op)
            {
                for (PreFlow pf : preFlows)
                    if (pf.flow.op == op && pf.flow.type == FlowType.COORD) latest = Math.max(latest, pf.early[0]);
            }
            for (int op = 0 ; op < txnCount ; ++op)
            {
                PreFlow coord = null, rec = null;
                for (PreFlow pf : preFlows)
                {
                    if (pf.flow.op == op && pf.flow.type == FlowType.COORD) coord = pf;
                    if (pf.flow.op == op && pf.flow.type == FlowType.REC && pf.flow.index == 1) rec = pf;
                }
                if (coord == null) continue;
                double after = common ? latest : coord.early[0];
                if (rec == null)
                {
                    if (coord.flow.crashAfter < 0 && random.decide(options.coordinatorCrashChance))
                        crashPreFlowExact(random, coord);
                    rec = drawPreFlow(random, options, op, FlowType.REC, 1, after);
                    int at = preFlows.indexOf(coord) + 1;
                    while (at < preFlows.size() && preFlows.get(at).flow.op == op && preFlows.get(at).flow.type == FlowType.REC) ++at;
                    preFlows.add(at, rec);
                }
                else if (common)
                {
                    drawPositions(rec, after, random);
                }
            }
            repair(preFlows, preFaults, random);
        }

        // slowChance = 1.0
        if (random.decide(1.0f))
        {
            random.nextDouble();
            random.nextLong();
        }

        // scatterChance = 0.5, scatterParts = 6
        for (PreFlow pf : preFlows)
        {
            for (int i = 0 ; i < pf.flow.slots ; ++i)
            {
                if (random.decide(0.5f))
                {
                    pf.scatterAt[i] = new double[6];
                    for (int k = 0 ; k < 6 ; ++k)
                    {
                        pf.scatterAt[i][k] = pf.early[i] + random.nextDouble() * (1 - pf.early[i]);
                        pick(random, Fate.values(), options.fateWeights);
                    }
                }
            }
        }

        // maybeRecoverChance = 0.1
        for (PreFlow pf : preFlows)
            if (pf.flow.type == FlowType.REC)
                pf.maybeRecover = random.decide(0.1f);

        // adhocChance = 1.0
        if (random.decide(1.0f))
            schedule.unplannedSeed = random.nextLong() | 1;

        // directRecoverChance = 0.6, directInvalidateChance = 0.15
        for (PreFlow pf : preFlows)
        {
            if (pf.flow.type == FlowType.REC)
            {
                float u = random.nextFloat();
                float rest = 0.9f;
                float recover = 0.6f / rest, invalidate = 0.15f / rest;
                pf.via = pf.maybeRecover ? RecoveryStart.PREPARE : u < recover ? RecoveryStart.RECOVER : u < recover + invalidate ? RecoveryStart.INVALIDATE : RecoveryStart.PREPARE;
            }
        }

        // drawPlace
        for (PreFlow pf : preFlows)
        {
            if (pf.flow.type == FlowType.REC)
            {
                float[] weights = options.placeWeights.clone();
                if (txnCount <= 1)
                {
                    weights[Roles.PLACEMENT.index(Roles.Role.Y_COORD)] = 0;
                    weights[Roles.PLACEMENT.index(Roles.Role.BOTH)] = 0;
                    weights[Roles.PLACEMENT.index(Roles.Role.Y_ONLY)] = 0;
                }
                pf.flow.place = pick(random, Roles.PLACEMENT.values(), weights);
                pf.flow.placeIndex = random.nextInt(1 << 16);
                pf.flow.entryDraw = random.nextFloat();
                if (materialiseO8)
                {
                    // Note: at 321472c9, since entryDraw was NOT NaN (drawPlace set it!), Starts.directStart ALREADY used entryDraw!
                    // Wait: let's check whether Starts.directStart at 321472c9 used entryDraw or maybeRecover/via!
                }
            }
        }

        // shardIndex
        schedule.invalidateHomeWeight = options.invalidateHomeWeight;
        for (PreFlow pf : preFlows)
            if (pf.flow.type == FlowType.REC)
                pf.flow.shardIndex = random.nextInt(1 << 16);

        // fetchSeed
        schedule.fetchChances = options.fetchChances.clone();
        schedule.fetchSeed = random.nextLong() | 1;

        // tailSeed
        schedule.tailActionChance = options.tailActionChance;
        schedule.tailSeed = random.nextLong() | 1;

        // startIndex
        for (PreFlow pf : preFlows)
            if (pf.flow.type == FlowType.REC)
                random.nextInt(1 << 16);

        // crashNodeChance = 0.1
        for (PreFlow pf : preFlows)
        {
            if (pf.flow.crashAfter >= 0)
            {
                pf.flow.crashNode = random.decide(options.crashNodeChance);
                double ch = pf.flow.crashNode && random.decide(options.healChance) ? random.nextDouble() : Double.NaN;
                pf.flow.crashHeal = Double.isNaN(ch) ? Double.NaN : pf.crash + ch * (1 - pf.crash);
            }
        }

        // perShardChance = 0.5, shardGenes = 3
        for (PreFlow pf : preFlows)
        {
            for (int i = 0 ; i < pf.flow.slots ; ++i)
            {
                if (random.decide(0.5f))
                {
                    for (int k = 0 ; k < 3 ; ++k)
                    {
                        pickIndexFloats(random, SHAPE_WEIGHTS);
                        random.nextFloat();
                        pick(random, Fate.values(), options.fateWeights);
                    }
                }
            }
        }

        for (PreFlow pf : preFlows)
            schedule.flows.add(pf.flow);

        // ScheduleConfig.draw
        schedule.txnConfig = new ArrayList<>();
        for (int op = 0 ; op < txnCount ; ++op)
        {
            ScheduleConfig.TxnConfig tc = new ScheduleConfig.TxnConfig();
            tc.coordinatorRole = pick(random, Roles.COORDINATOR.values(), options.coordinatorRoleWeights);
            tc.coordinatorIndex = random.nextInt(1 << 16);
            tc.votes = options.voteChance > 0 && random.decide(options.voteChance);
            if (tc.votes)
            {
                tc.voteCount = random.nextFloat();
                tc.voteSeed = random.nextLong();
                tc.rejectChance = random.decide(options.voteRejectDrawChance) ? random.nextFloat() * options.voteMaxRejectChance : 0f;
                tc.farChance = random.nextFloat();
            }
            schedule.txnConfig.add(tc);
        }
        schedule.electorates = new ScheduleConfig.ElectorateGenes[Math.max(1, options.electorateGenes)];
        for (int i = 0 ; i < schedule.electorates.length ; ++i)
        {
            if (options.electorateChance > 0 && random.decide(options.electorateChance))
            {
                ScheduleConfig.ElectorateGenes eg = new ScheduleConfig.ElectorateGenes();
                eg.excess = random.nextInt(options.electorateExcessWeights.length);
                eg.seed = random.nextLong();
                schedule.electorates[i] = eg;
            }
        }

        // levelsSeed and levels parameters
        schedule.levelsSeed = random.nextLong() | 1;
        schedule.cutLevelWeights = options.cutLevelWeights.clone();
        int profile = Schedule.preAcceptCutProfileIndex(options, schedule.levelsSeed);
        if (profile <= 0) schedule.preAcceptCutWeights = options.preAcceptCutWeights.clone();
        else if (profile == 2) schedule.preAcceptCutWeights = null;
        else
        {
            schedule.preAcceptCutWeights = new float[options.preAcceptCutWeights.length];
            for (int i = 0 ; i < schedule.preAcceptCutWeights.length ; ++i)
                schedule.preAcceptCutWeights[i] = (options.preAcceptCutWeights[i] + (i < options.cutLevelWeights.length ? options.cutLevelWeights[i] : 0f)) / 2;
        }
        schedule.slowLevelWeights = options.slowLevelWeights == null ? null : options.slowLevelWeights.clone();
        schedule.timeoutDelayWeights = options.timeoutDelayWeights == null ? null : options.timeoutDelayWeights.clone();
        schedule.replyFateWeights = options.replyFateWeights == null ? null : options.replyFateWeights.clone();
        schedule.levelsCatchUpOwn = options.levelsCatchUpOwn;
        schedule.crashReplyWeights = options.crashReplyWeights.clone();
        schedule.fateWeights = options.fateWeights.clone();
        schedule.modeWeights = options.modeWeights.clone();
        schedule.kindActivity = options.kindActivity.clone();
        schedule.catchUpPreAccept = options.catchUpPreAccept.clone();
        schedule.catchUpAccept = options.catchUpAccept.clone();
        schedule.catchUpCommit = options.catchUpCommit.clone();
        schedule.catchUpAux = options.catchUpAux.clone();
        schedule.placeBeforeChance = options.placeBeforeChance;
        schedule.insideLevelWeights = options.insideLevelWeights.clone();
        schedule.suspectChance = options.suspectChance;
        schedule.suspectWeights = options.suspectWeights.clone();
        schedule.levelsPerShardChance = options.perShardChance;
        schedule.anchorUnrelatedChance = options.anchorUnrelatedChance;
        schedule.anchorOtherChance = options.anchorOtherChance;
        schedule.recoveryYHeadWeights = options.recoveryYHeadWeights.clone();
        schedule.cutHeadWeights = options.cutHeadWeights.clone();
        schedule.catchUpHeadWeights = options.catchUpHeadWeights.clone();
        schedule.supersededWeights = options.supersededWeights.clone();
        schedule.suspectDeliverChance = options.suspectDeliverChance;
        schedule.pairTimestampChance = options.pairTimestampChance;
        schedule.pairTimestampWeights = options.pairTimestampWeights.clone();
        schedule.recoveryAnchorWeights = options.recoveryAnchorWeights.clone();
        long z = schedule.levelsSeed ^ 0xA7C40F11EL;
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        z = z ^ (z >>> 31);
        double u = (z >>> 11) * 0x1.0p-53;
        boolean alt = options.coordinatorAnchorProfileChance > 0 && u < options.coordinatorAnchorProfileChance;
        schedule.coordinatorAnchorWeights = (alt ? options.coordinatorAnchorProfileWeights : options.coordinatorAnchorWeights).clone();
        schedule.anchorAllChance = options.anchorAllChance;
        if (!random.decide(options.replyImmediateChance))
        {
            schedule.replies = Replies.LEVELLED;
            schedule.replyLevelWeights = options.replyLevelWeights.clone();
            schedule.replyCatchUpWeights = options.replyCatchUpWeights.clone();
        }

        if (materialiseO2)
        {
            // Materialise roundGenes for all standard round keys using generation-4's drawnRoundGenes
            String[] kinds = { "PA", "AC", "CM", "AP", "BR" };
            Levels.RoundKind[] rks = { Levels.RoundKind.PRE_ACCEPT, Levels.RoundKind.ACCEPT, Levels.RoundKind.COMMIT, Levels.RoundKind.APPLY, Levels.RoundKind.RECOVER };
            for (FlowGenes fg : schedule.flows)
            {
                for (int k = 0 ; k < kinds.length ; ++k)
                {
                    for (int occ = 0 ; occ < 3 ; ++occ)
                    {
                        String key = fg.label() + "/" + kinds[k] + "#" + occ;
                        RoundGenes rg = drawnRoundGenesGen4(schedule, key, rks[k]);
                        schedule.roundGenes.put(key, rg);
                    }
                }
                // Also auxiliary rounds like RECOVER_AWAIT, FETCH, READ
                for (int op = 0 ; op < txnCount ; ++op)
                {
                    for (String aux : new String[] { "RECOVER_AWAIT", "FETCH", "READ", "AWAIT" })
                    {
                        String key = fg.label() + "@n:T" + op + ":" + aux;
                        schedule.roundGenes.put(key, drawnRoundGenesGen4(schedule, key, Levels.RoundKind.AUX));
                    }
                }
            }
        }
        return schedule;
    }

    private static long mix(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    private static double unitOf(long hash)
    {
        return (hash >>> 11) * 0x1.0p-53;
    }

    private static int pickIdx(float[] weights, double u)
    {
        float total = 0;
        for (float w : weights) total += w;
        double r = u * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0 && weights[i] > 0) return i;
        }
        for (int i = weights.length - 1 ; i >= 0 ; --i) if (weights[i] > 0) return i;
        return 0;
    }

    private static RoundGenes drawnRoundGenesGen4(Schedule s, String key, Levels.RoundKind kind)
    {
        long u = mix(s.levelsSeed ^ mix(key.hashCode()));
        float[] weights = (kind == Levels.RoundKind.PRE_ACCEPT && s.preAcceptCutWeights != null ? s.preAcceptCutWeights : s.cutLevelWeights).clone();
        if (kind != Levels.RoundKind.PRE_ACCEPT) weights[Levels.CUT.index(Levels.Level.FAST)] = 0;
        Levels.Level cut = Levels.CUT.at(pickIdx(weights, unitOf(mix(u + 1))));
        Fate fate = Fate.values()[pickIdx(s.fateWeights, unitOf(mix(u + 3)))];
        boolean active = unitOf(mix(u + 6)) < GEN4_KIND_ACTIVITY[kind.ordinal()];
        Mode mode = active ? Mode.values()[pickIdx(GEN4_MODE_WEIGHTS, unitOf(mix(u + 7)))] : Mode.NONE;
        Levels.Level reply = Levels.Level.ALL;
        if (s.replies == Replies.LEVELLED)
        {
            float[] replyWeights = s.replyLevelWeights.clone();
            if (kind != Levels.RoundKind.PRE_ACCEPT) replyWeights[Levels.REPLY.index(Levels.Level.FAST)] = 0;
            reply = Levels.REPLY.at(pickIdx(replyWeights, unitOf(mix(u + 9))));
        }
        return new RoundGenes(cut, (float) unitOf(mix(u + 2)), mix(u + 4), fate, mix(u + 5), mode, mix(u + 8), reply);
    }

    static void runFunnel(int numRuns)
    {
        String baseOpts = KnownDetections.NARROW + KnownDetections.SCHEDULE;
        ScenarioOptions opts = ScenarioOptions.fromArgs(baseOpts);
        FaultBench.config("recover-await-committed").apply();

        int total = 0;
        int f0_twoOps = 0;
        int f1_teSlowAccept = 0;
        int f2_awaitSimple = 0;
        int f3_activated = 0;
        int f4_awaitWitnessedAccept = 0;
        int f5_commit0NotStabilised = 0;
        int f6_commit0NarrowC0 = 0;
        int f7_laterRecSendsAcceptB1 = 0;
        int f8_acceptB1QuorumUnwitnessedTL = 0;
        int f9_detected = 0;

        // Sub-diagnostics on F4 (awaitWitnessedAccept), F5, F6, F7:
        int f4_tlPreAcceptTotalLeRMinusQs = 0;
        int f4_tlPreAcceptAtAwaitLeRMinusQs = 0;
        int f6_hasLaterBeginRecTE = 0;
        int f6_laterRecFoundCommitted = 0;
        int f6_unionWlC0Narrow = 0;
        int f7_unionWlC0Narrow = 0;
        int f7_paTLWideBeforeAcceptB1 = 0;
        int f7_recTLWideBeforeAcceptB1 = 0;
        int f7_acceptB1SentBeforeAwait = 0;
        int f7_acceptB1SentAfterAwait = 0;
        int f7_acceptB1DeferredPastAwait = 0;

        // Marginal counts across F0 (all 2-op runs):
        int m_tlCoordStopsAtPreAccept = 0;
        int m_tlPreAcceptTotalLeRMinusQs = 0;
        int m_teUnstabilisedCommit0 = 0;
        int m_teNarrowCommit0 = 0;
        int m_teLaterAcceptAfterCommit0 = 0;
        int m_teLaterAcceptUnwitnessedTL = 0;

        RandomSource seedGen = new DefaultRandom(mixSeed(81L));
        for (int i = 0 ; i < numRuns ; ++i)
        {
            long seed = seedGen.nextLong();
            Genome g = Genome.random(seed, opts);
            ++total;
            if (g.plans.size() < 2) continue;
            ++f0_twoOps;

            DirectedBurn.Result r = new DirectedBurn.Result();
            r.hashDecisions = false;
            r.recordParts = true;
            String outcome = FaultBench.outcome(g, r);

            accord.primitives.TxnId t0 = accord.test.impl.directed.schedule.Families.txnId(r.director, 0);
            accord.primitives.TxnId t1 = accord.test.impl.directed.schedule.Families.txnId(r.director, 1);
            int opE = (t0 != null && t1 != null) ? (t0.compareTo(t1) < 0 ? 0 : 1)
                                                 : (g.plans.get(1).txnIdOrder == Plan.TxnIdOrder.INVERTED ? 1 : 0);
            if (!r.features.containsKey("T" + (1 - opE) + ":RECOVER_AWAIT_SIMPLE") && r.features.containsKey("T" + opE + ":RECOVER_AWAIT_SIMPLE"))
                opE = 1 - opE;
            int opL = 1 - opE;
            String labelE = "T" + opE, labelL = "T" + opL;

            accord.topology.Shard shard = accord.test.impl.directed.schedule.Families.shard(r.director);
            int rf = shard.rf;
            int qs = shard.slowQuorumSize;

            List<accord.test.impl.directed.schedule.Round> teAccepts = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> teCommits = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> teStables = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> teRecovers = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> tlPreAccepts = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> tlRecovers = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> tlAccepts = new ArrayList<>();
            List<accord.test.impl.directed.schedule.Round> tlAllRounds = new ArrayList<>();
            for (accord.test.impl.directed.schedule.Round round : r.parts.rounds)
            {
                String fl = round.flow.label(Integer.MAX_VALUE);
                int dot = fl.indexOf('.');
                String flowTx = dot > 0 ? fl.substring(0, dot) : fl;
                String tx = round.txn != null ? round.txn : flowTx;
                if (round.kind.equals("RECOVER_AWAIT")) continue;
                if (labelE.equals(tx))
                {
                    if (round.kind.equals("ACCEPT")) teAccepts.add(round);
                    else if (round.kind.equals("COMMIT") && round.occurrence == 1) teCommits.add(round);
                    else if (round.kind.equals("COMMIT") && round.occurrence == 2) teStables.add(round);
                    else if (round.kind.equals("BEGIN_RECOVER")) teRecovers.add(round);
                }
                else if (labelL.equals(tx))
                {
                    tlAllRounds.add(round);
                    if (round.kind.equals("PRE_ACCEPT")) tlPreAccepts.add(round);
                    else if (round.kind.equals("BEGIN_RECOVER")) tlRecovers.add(round);
                    else if (round.kind.equals("ACCEPT")) tlAccepts.add(round);
                }
            }

            boolean tlCoordDidNotAccept = true;
            for (accord.test.impl.directed.schedule.Round ra : tlAccepts)
                if (ra.ballot == 0) tlCoordDidNotAccept = false;
            if (tlCoordDidNotAccept) ++m_tlCoordStopsAtPreAccept;

            int tlPreAcceptTotal = countShardWitnesses(shard, tlPreAccepts, Long.MAX_VALUE);
            if (tlPreAcceptTotal >= 1 && tlPreAcceptTotal <= rf - qs) ++m_tlPreAcceptTotalLeRMinusQs;

            // Check unstabilised Commit(b0, T_E) and narrow C0 (1 <= |C0| <= rf - qs):
            accord.test.impl.directed.schedule.Round bestUnstabCommit = null;
            int bestC0Size = Integer.MAX_VALUE;
            for (accord.test.impl.directed.schedule.Round cm : teCommits)
            {
                boolean hasStable = false;
                for (accord.test.impl.directed.schedule.Round st : teStables)
                    if (st.flow == cm.flow && st.ballot == cm.ballot) hasStable = true;
                if (!hasStable)
                {
                    int c0 = countEffectiveC0(shard, cm, teRecovers);
                    if (bestUnstabCommit == null || c0 < bestC0Size)
                    {
                        bestUnstabCommit = cm;
                        bestC0Size = c0;
                    }
                }
            }
            if (bestUnstabCommit != null)
            {
                ++m_teUnstabilisedCommit0;
                if (bestC0Size >= 1 && bestC0Size <= rf - qs) ++m_teNarrowCommit0;
                accord.test.impl.directed.schedule.Round laterAcc = null;
                for (accord.test.impl.directed.schedule.Round acc : teAccepts)
                    if (acc.ballot > bestUnstabCommit.ballot && acc.sentAt > bestUnstabCommit.sentAt) laterAcc = acc;
                if (laterAcc != null)
                {
                    ++m_teLaterAcceptAfterCommit0;
                    if (countUnwitnessedAcceptReplies(shard, laterAcc, tlAllRounds) >= qs)
                        ++m_teLaterAcceptUnwitnessedTL;
                }
            }

            boolean teSlowBumped = !teAccepts.isEmpty()
                                   || r.features.containsKey(labelL + ":RECOVER_REPLY_WAIT_ACCEPTED")
                                   || r.features.containsKey(labelL + ":RECOVER_REPLY_WAIT_UNSTABLE_DEP")
                                   || r.features.containsKey(labelL + ":RECOVER_AWAIT_SIMPLE");
            if (!teSlowBumped) continue;
            ++f1_teSlowAccept;

            if (!r.features.containsKey(labelL + ":RECOVER_AWAIT_SIMPLE")) continue;
            ++f2_awaitSimple;

            if (!r.activatedAt.containsKey("RECOVER_AWAIT_COMMITTED_DEPS")) continue;
            ++f3_activated;

            if (!r.features.containsKey(labelL + ":RECOVER_AWAIT_REPLY_WITNESSED") || !r.features.containsKey(labelL + ":RECOVER_AWAITED_ACCEPT")) continue;
            ++f4_awaitWitnessedAccept;

            long awaitCall = r.activatedAt.get("RECOVER_AWAIT_COMMITTED_DEPS");
            if (tlPreAcceptTotal >= 1 && tlPreAcceptTotal <= rf - qs) ++f4_tlPreAcceptTotalLeRMinusQs;
            int tlPaAtAwait = countShardWitnesses(shard, tlPreAccepts, awaitCall);
            if (tlPaAtAwait >= 1 && tlPaAtAwait <= rf - qs) ++f4_tlPreAcceptAtAwaitLeRMinusQs;

            if (bestUnstabCommit == null) continue;
            ++f5_commit0NotStabilised;

            if (bestC0Size < 1 || bestC0Size > rf - qs) continue;
            ++f6_commit0NarrowC0;

            int unionAtAwait = countUnionWlC0(shard, bestUnstabCommit, teRecovers, tlPreAccepts, awaitCall);
            if (unionAtAwait <= rf - qs) ++f6_unionWlC0Narrow;

            boolean hasLaterRec = false;
            for (accord.test.impl.directed.schedule.Round rec : teRecovers)
                if (rec.ballot > bestUnstabCommit.ballot) hasLaterRec = true;
            if (hasLaterRec) ++f6_hasLaterBeginRecTE;
            if (r.features.containsKey(labelE + ":RECOVER_FOUND_COMMITTED")) ++f6_laterRecFoundCommitted;

            // Find a competing recovery Accept(b1, T_E) with b1 > b0 (after bestUnstabCommit):
            accord.test.impl.directed.schedule.Round laterAccept = null;
            for (accord.test.impl.directed.schedule.Round acc : teAccepts)
            {
                if (acc.ballot > bestUnstabCommit.ballot && acc.sentAt > bestUnstabCommit.sentAt)
                    laterAccept = acc;
            }
            if (laterAccept == null) continue;
            ++f7_laterRecSendsAcceptB1;

            int unionAtAcceptB1 = countUnionWlC0(shard, bestUnstabCommit, teRecovers, tlPreAccepts, laterAccept.sentAt);
            if (unionAtAcceptB1 <= rf - qs) ++f7_unionWlC0Narrow;

            int paBeforeAccept = countShardWitnesses(shard, tlPreAccepts, laterAccept.sentAt);
            int allTLBeforeAccept = countShardWitnesses(shard, tlAllRounds, laterAccept.sentAt);
            if (paBeforeAccept > rf - qs) ++f7_paTLWideBeforeAcceptB1;
            else if (allTLBeforeAccept > rf - qs) ++f7_recTLWideBeforeAcceptB1;

            if (laterAccept.sentAt <= awaitCall)
            {
                ++f7_acceptB1SentBeforeAwait;
                long maxRepCall = 0;
                for (Long rc : laterAccept.replyDelivered.values()) maxRepCall = Math.max(maxRepCall, rc);
                if (maxRepCall > awaitCall) ++f7_acceptB1DeferredPastAwait;
            }
            else
            {
                ++f7_acceptB1SentAfterAwait;
            }

            int unwitnessedReplies = countUnwitnessedAcceptReplies(shard, laterAccept, tlAllRounds);
            if (allTLBeforeAccept <= rf - qs || unwitnessedReplies >= qs)
            {
                System.out.println("  [CANDIDATE F7] seed=" + seed + " outcome=" + outcome
                                   + " rf=" + rf + " qs=" + qs + " e=" + shard.fastPathElectorateSize + " qf=" + shard.simpleFastQuorumSize
                                   + " c0=" + bestC0Size + " b0=" + bestUnstabCommit.ballot + " b1=" + laterAccept.ballot
                                   + " laterAccept.sentAt=" + laterAccept.sentAt + " awaitCall=" + awaitCall
                                   + " paBeforeAccept=" + paBeforeAccept + " allTLBeforeAccept=" + allTLBeforeAccept
                                   + " unwitnessedReplies=" + unwitnessedReplies);
            }
            if (unwitnessedReplies < qs) continue;
            ++f8_acceptB1QuorumUnwitnessedTL;

            if (!outcome.equals("passed") && !outcome.equals("limit"))
                ++f9_detected;
        }

        System.out.println("=== SEQUENTIAL FUNNEL OVER " + total + " GENERATION-5 RUNS ===");
        System.out.printf("  F0 2 conflicting ops (T_E < T_L):                 %6d / %6d (%.4f)%n", f0_twoOps, total, (double) f0_twoOps / total);
        System.out.printf("  F1 T_E slow-path Accept(b0) sent/bumped (> T_L):  %6d / %6d (%.4f of F0, %.4f of all)%n", f1_teSlowAccept, f0_twoOps, (double) f1_teSlowAccept / f0_twoOps, (double) f1_teSlowAccept / total);
        System.out.printf("  F2 RECOVER_AWAIT_SIMPLE (REC(T_L) awaits T_E):    %6d / %6d (%.4f of F1, %.5f of all)%n", f2_awaitSimple, f1_teSlowAccept, (double) f2_awaitSimple / f1_teSlowAccept, (double) f2_awaitSimple / total);
        System.out.printf("  F3 RECOVER_AWAIT_COMMITTED_DEPS activated:        %6d / %6d (%.4f of F2, %.5f of all)%n", f3_activated, f2_awaitSimple, (double) f3_activated / f2_awaitSimple, (double) f3_activated / total);
        System.out.printf("  F4 RecoverAwait witnessed T_L & accepted:         %6d / %6d (%.4f of F3, %.5f of all)%n", f4_awaitWitnessedAccept, f3_activated, (double) f4_awaitWitnessedAccept / f3_activated, (double) f4_awaitWitnessedAccept / total);
        System.out.printf("  F5 Commit(b0, T_E) unstabilised (no COMMIT#2):    %6d / %6d (%.4f of F4, %.5f of all)%n", f5_commit0NotStabilised, f4_awaitWitnessedAccept, (double) f5_commit0NotStabilised / Math.max(1, f4_awaitWitnessedAccept), (double) f5_commit0NotStabilised / total);
        System.out.printf("  F6 Commit(b0, T_E) narrow (1 <= |C0| <= r - qs):  %6d / %6d (%.4f of F5, %.6f of all)%n", f6_commit0NarrowC0, f5_commit0NotStabilised, (double) f6_commit0NarrowC0 / Math.max(1, f5_commit0NotStabilised), (double) f6_commit0NarrowC0 / total);
        System.out.printf("     -> of F6, |W_L(PreAccept) U C0| <= r - qs:     %6d / %6d%n", f6_unionWlC0Narrow, f6_commit0NarrowC0);
        System.out.printf("     -> of F6, has later BeginRecovery(b1 > b0):    %6d / %6d (found Committed in C0: %d)%n", f6_hasLaterBeginRecTE, f6_commit0NarrowC0, f6_laterRecFoundCommitted);
        System.out.printf("  F7 Later REC(T_E, b1 > b0) sends Accept(b1):      %6d / %6d (%.4f of F6, %.6f of all)%n", f7_laterRecSendsAcceptB1, f6_commit0NarrowC0, (double) f7_laterRecSendsAcceptB1 / Math.max(1, f6_commit0NarrowC0), (double) f7_laterRecSendsAcceptB1 / total);
        System.out.printf("     -> of F7, |W_L(PreAccept) U C0| <= r - qs:     %6d / %6d%n", f7_unionWlC0Narrow, f7_laterRecSendsAcceptB1);
        System.out.printf("     -> of F7, PreAccept(T_L) > r-qs at Accept(b1): %6d / %6d%n", f7_paTLWideBeforeAcceptB1, f7_laterRecSendsAcceptB1);
        System.out.printf("     -> of F7, Rec/Accept(T_L) > r-qs at Accept(b1):%6d / %6d%n", f7_recTLWideBeforeAcceptB1, f7_laterRecSendsAcceptB1);
        System.out.printf("     -> of F7, Accept(b1) sent BEFORE RecoverAwait: %6d / %6d (deferred past Await: %d)%n", f7_acceptB1SentBeforeAwait, f7_laterRecSendsAcceptB1, f7_acceptB1DeferredPastAwait);
        System.out.printf("     -> of F7, Accept(b1) sent AFTER RecoverAwait:  %6d / %6d%n", f7_acceptB1SentAfterAwait, f7_laterRecSendsAcceptB1);
        System.out.printf("  F8 Accept(b1) quorum (>= qs) unwitnessed by T_L:  %6d / %6d (%.4f of F7, %.6f of all)%n", f8_acceptB1QuorumUnwitnessedTL, f7_laterRecSendsAcceptB1, (double) f8_acceptB1QuorumUnwitnessedTL / Math.max(1, f7_laterRecSendsAcceptB1), (double) f8_acceptB1QuorumUnwitnessedTL / total);
        System.out.printf("  F9 Detected (invariant / agreement):              %6d / %6d%n", f9_detected, total);
        System.out.println("=== MARGINAL (OVER F0) & CONDITIONAL (OVER F4) BREAKDOWN ===");
        System.out.printf("  [marginal / F0] COORD(T_L) stops at PRE_ACCEPT:       %6d / %6d (%.4f)%n", m_tlCoordStopsAtPreAccept, f0_twoOps, (double) m_tlCoordStopsAtPreAccept / f0_twoOps);
        System.out.printf("  [marginal / F0] PreAccept(T_L) total <= r-qs:         %6d / %6d (%.4f)%n", m_tlPreAcceptTotalLeRMinusQs, f0_twoOps, (double) m_tlPreAcceptTotalLeRMinusQs / f0_twoOps);
        System.out.printf("  [marginal / F0] T_E has unstabilised Commit(b0):      %6d / %6d (%.4f)%n", m_teUnstabilisedCommit0, f0_twoOps, (double) m_teUnstabilisedCommit0 / f0_twoOps);
        System.out.printf("  [marginal / F0] T_E has narrow Commit(b0) (<= r-qs):  %6d / %6d (%.4f)%n", m_teNarrowCommit0, f0_twoOps, (double) m_teNarrowCommit0 / f0_twoOps);
        System.out.printf("  [marginal / F0] T_E has Accept(b1 > b0) after cm0:    %6d / %6d (%.4f)%n", m_teLaterAcceptAfterCommit0, f0_twoOps, (double) m_teLaterAcceptAfterCommit0 / f0_twoOps);
        System.out.printf("  [marginal / F0] T_E Accept(b1 > b0) unwitnessed T_L:  %6d / %6d (%.5f)%n", m_teLaterAcceptUnwitnessedTL, f0_twoOps, (double) m_teLaterAcceptUnwitnessedTL / f0_twoOps);
        System.out.printf("  [cond / F4]     PreAccept(T_L) total <= r-qs:         %6d / %6d (%.4f)%n", f4_tlPreAcceptTotalLeRMinusQs, f4_awaitWitnessedAccept, (double) f4_tlPreAcceptTotalLeRMinusQs / Math.max(1, f4_awaitWitnessedAccept));
        System.out.printf("  [cond / F4]     PreAccept(T_L) at Await <= r-qs:      %6d / %6d (%.4f)%n", f4_tlPreAcceptAtAwaitLeRMinusQs, f4_awaitWitnessedAccept, (double) f4_tlPreAcceptAtAwaitLeRMinusQs / Math.max(1, f4_awaitWitnessedAccept));
    }

    private static int countShardWitnesses(accord.topology.Shard shard, List<accord.test.impl.directed.schedule.Round> rounds, long maxCall)
    {
        int count = 0;
        for (accord.local.Node.Id node : shard.nodes)
            if (witnessedBefore(node, maxCall, rounds))
                ++count;
        return count;
    }

    private static int countUnionWlC0(accord.topology.Shard shard, accord.test.impl.directed.schedule.Round cm0,
                                      List<accord.test.impl.directed.schedule.Round> teRecovers,
                                      List<accord.test.impl.directed.schedule.Round> tlPreAccepts, long maxCall)
    {
        int count = 0;
        for (accord.local.Node.Id node : shard.nodes)
        {
            boolean inWl = witnessedBefore(node, maxCall, tlPreAccepts);
            boolean inC0 = false;
            long cmAt = Long.MAX_VALUE;
            if (node.equals(cm0.flow.node)) cmAt = cm0.sentAt;
            else if (cm0.delivered.containsKey(node)) cmAt = cm0.delivered.get(node);
            if (cmAt != Long.MAX_VALUE)
            {
                boolean rejectedByPromise = false;
                for (accord.test.impl.directed.schedule.Round rec : teRecovers)
                {
                    if (rec.ballot <= cm0.ballot) continue;
                    long recAt = node.equals(rec.flow.node) ? rec.sentAt : rec.delivered.getOrDefault(node, Long.MAX_VALUE);
                    if (recAt < cmAt) { rejectedByPromise = true; break; }
                }
                if (!rejectedByPromise) inC0 = true;
            }
            if (inWl || inC0) ++count;
        }
        return count;
    }

    private static int countEffectiveC0(accord.topology.Shard shard, accord.test.impl.directed.schedule.Round cm0, List<accord.test.impl.directed.schedule.Round> teRecovers)
    {
        int count = 0;
        for (accord.local.Node.Id node : shard.nodes)
        {
            long cmAt = Long.MAX_VALUE;
            if (node.equals(cm0.flow.node)) cmAt = cm0.sentAt;
            else if (cm0.delivered.containsKey(node)) cmAt = cm0.delivered.get(node);
            if (cmAt == Long.MAX_VALUE) continue;
            // Check if node promised a higher ballot b1 > cm0.ballot BEFORE cmAt:
            boolean rejectedByPromise = false;
            for (accord.test.impl.directed.schedule.Round rec : teRecovers)
            {
                if (rec.ballot <= cm0.ballot) continue;
                long recAt = node.equals(rec.flow.node) ? rec.sentAt : rec.delivered.getOrDefault(node, Long.MAX_VALUE);
                if (recAt < cmAt) { rejectedByPromise = true; break; }
            }
            if (!rejectedByPromise) ++count;
        }
        return count;
    }

    private static int countUnwitnessedAcceptReplies(accord.topology.Shard shard, accord.test.impl.directed.schedule.Round laterAccept, List<accord.test.impl.directed.schedule.Round> tlAllRounds)
    {
        int unwitnessedReplies = 0;
        accord.local.Node.Id sender = laterAccept.flow.node;
        if (sender != null && shard.contains(sender) && !witnessedBefore(sender, laterAccept.sentAt, tlAllRounds))
            ++unwitnessedReplies;
        for (Map.Entry<accord.local.Node.Id, Long> e : laterAccept.replyDelivered.entrySet())
        {
            accord.local.Node.Id rep = e.getKey();
            Long delCall = laterAccept.delivered.get(rep);
            if (delCall != null && shard.contains(rep) && !witnessedBefore(rep, delCall, tlAllRounds))
                ++unwitnessedReplies;
        }
        return unwitnessedReplies;
    }

    private static boolean witnessedBefore(accord.local.Node.Id node, long call,
                                           List<accord.test.impl.directed.schedule.Round> tlRounds)
    {
        for (accord.test.impl.directed.schedule.Round r : tlRounds)
        {
            if (node.equals(r.flow.node) && r.sentAt <= call) return true;
            Long del = r.delivered.get(node);
            if (del != null && del <= call) return true;
        }
        return false;
    }

    static void dumpSeed(long seed)
    {
        String baseOpts = KnownDetections.NARROW + KnownDetections.SCHEDULE;
        ScenarioOptions opts = ScenarioOptions.fromArgs(baseOpts);
        FaultBench.config("recover-await-committed").apply();
        Genome g = Genome.random(seed, opts);
        DirectedBurn.Result r = new DirectedBurn.Result();
        r.hashDecisions = false;
        r.recordParts = true;
        String out = FaultBench.outcome(g, r);
        System.out.println("=== DUMP seed=" + seed + " outcome=" + out + " decisions=" + r.decisions + " ===");
        for (int i = 0 ; i < g.plans.size() ; ++i)
            System.out.println("  plan[" + i + "]: " + g.plans.get(i));
        System.out.println("  activatedAt=" + r.activatedAt);
        System.out.println("  features=" + r.features);
        r.parts.dump(System.out);
        System.out.println("  schedule:\n" + r.director.schedule.toText());
    }

    public static void main(String[] args)
    {
        if (args.length > 0 && args[0].equals("-dump"))
        {
            for (int i = 1 ; i < args.length ; ++i)
                dumpSeed(Long.parseLong(args[i]));
            System.exit(0);
        }
        if (args.length > 0 && args[0].equals("-funnel"))
        {
            runFunnel(args.length > 1 ? Integer.parseInt(args[1]) : 10000);
            System.exit(0);
        }
        String baseOpts = KnownDetections.NARROW + KnownDetections.SCHEDULE;
        ScenarioOptions opts = ScenarioOptions.fromArgs(baseOpts);
        FaultBench.config("recover-await-committed").apply();

        long[] seeds = { 1543139182084792422L, -7591234820111947251L };
        int[] gens = { 4, 3 };

        for (int s = 0 ; s < seeds.length ; ++s)
        {
            long gSeed = seeds[s];
            int gen = gens[s];
            Genome g = Genome.parse(Long.toString(gSeed), opts);
            System.out.println("=== Genome " + gSeed + " (gen " + gen + "), plans=" + g.plans.size() + ", baseSeed=" + g.baseSeed + ", directorSeed=" + g.directorSeed + " ===");
            for (int i = 0 ; i < g.plans.size() ; ++i)
                System.out.println("  plan[" + i + "]: " + g.plans.get(i));

            // 1. As drawn by gen-5 directly:
            DirectedBurn.Result rGen5 = new DirectedBurn.Result();
            rGen5.hashDecisions = false;
            String outGen5 = FaultBench.outcome(g, rGen5);
            System.out.println("  [gen5 direct] outcome=" + outGen5);

            // 2. With reconstructed pre-rebaseline Schedule (P1 restored, gaps off, O2 as gen5):
            Schedule schedP1 = reconstructPreRebaseline(g.directorSeed, g.plans.size(), opts.scheduleOptions(), gen, false, false, true);
            DirectedBurn.Result rP1 = new DirectedBurn.Result();
            rP1.hashDecisions = false;
            rP1.schedule = schedP1;
            rP1.scheduleDirectorSeed = g.directorSeed;
            String outP1 = FaultBench.outcome(g, rP1);
            System.out.println("  [reconstructed P1 only, gen5 O2] outcome=" + outP1 + " decisions=" + rP1.decisions);

            // 3. With reconstructed pre-rebaseline Schedule + O2 materialised (P1 + O2 restored, gaps off):
            Schedule schedP1O2 = reconstructPreRebaseline(g.directorSeed, g.plans.size(), opts.scheduleOptions(), gen, true, false, true);
            DirectedBurn.Result rP1O2 = new DirectedBurn.Result();
            rP1O2.hashDecisions = false;
            rP1O2.schedule = schedP1O2;
            rP1O2.scheduleDirectorSeed = g.directorSeed;
            String outP1O2 = FaultBench.outcome(g, rP1O2);
            System.out.println("  [reconstructed P1 + O2, gaps off] outcome=" + outP1O2 + " decisions=" + rP1O2.decisions);

            // 4. Test varying tailSeed (isolating P2: the liveness tail change) on schedP1 and schedP1O2:
            int tailDetP1 = 0, tailDetP1O2 = 0;
            long firstTailSeedP1 = -1, firstTailSeedP1O2 = -1;
            String firstKindP1 = null, firstKindP1O2 = null;
            for (int t = 1 ; t <= 200 ; ++t)
            {
                long ts = mix(t);
                Schedule s1 = schedP1.copy();
                s1.tailSeed = ts;
                DirectedBurn.Result rt1 = new DirectedBurn.Result();
                rt1.hashDecisions = false;
                rt1.schedule = s1;
                rt1.scheduleDirectorSeed = g.directorSeed;
                String k1 = FaultBench.outcome(g, rt1);
                if (!k1.equals("passed") && !k1.equals("limit"))
                {
                    ++tailDetP1;
                    if (firstTailSeedP1 < 0) { firstTailSeedP1 = ts; firstKindP1 = k1; }
                }

                Schedule s2 = schedP1O2.copy();
                s2.tailSeed = ts;
                DirectedBurn.Result rt2 = new DirectedBurn.Result();
                rt2.hashDecisions = false;
                rt2.schedule = s2;
                rt2.scheduleDirectorSeed = g.directorSeed;
                String k2 = FaultBench.outcome(g, rt2);
                if (!k2.equals("passed") && !k2.equals("limit"))
                {
                    ++tailDetP1O2;
                    if (firstTailSeedP1O2 < 0) { firstTailSeedP1O2 = ts; firstKindP1O2 = k2; }
                }
            }
            System.out.println("  [varying tailSeed (P2) over 200 seeds] P1_only=" + tailDetP1 + "/200 (first=" + firstKindP1 + " @ tailSeed=" + firstTailSeedP1 + ")"
                               + ", P1+O2=" + tailDetP1O2 + "/200 (first=" + firstKindP1O2 + " @ tailSeed=" + firstTailSeedP1O2 + ")");

            // Check with gen-5 gap shares allowed (keepGapsOff = false):
            Schedule schedP1Gaps = reconstructPreRebaseline(g.directorSeed, g.plans.size(), opts.scheduleOptions(), gen, false, false, false);
            int tailDetGaps = 0;
            for (int t = 1 ; t <= 200 ; ++t)
            {
                Schedule sg = schedP1Gaps.copy();
                sg.tailSeed = mix(t);
                DirectedBurn.Result rtg = new DirectedBurn.Result();
                rtg.hashDecisions = false;
                rtg.schedule = sg;
                rtg.scheduleDirectorSeed = g.directorSeed;
                String kg = FaultBench.outcome(g, rtg);
                if (!kg.equals("passed") && !kg.equals("limit")) ++tailDetGaps;
            }
            System.out.println("  [varying tailSeed with gen5 gap weights on] det=" + tailDetGaps + "/200");

            // Verify control passes on first detecting tailSeed:
            if (firstTailSeedP1 != -1)
            {
                Schedule sDet = schedP1.copy();
                sDet.tailSeed = firstTailSeedP1;
                FaultBench.config("control").apply();
                DirectedBurn.Result rCtrl = new DirectedBurn.Result();
                rCtrl.hashDecisions = false;
                rCtrl.schedule = sDet;
                rCtrl.scheduleDirectorSeed = g.directorSeed;
                String ctrlOut = FaultBench.outcome(g, rCtrl);
                FaultBench.config("recover-await-committed").apply();
                DirectedBurn.Result rDet = new DirectedBurn.Result();
                rDet.hashDecisions = false;
                rDet.schedule = sDet;
                rDet.scheduleDirectorSeed = g.directorSeed;
                rDet.recordParts = true;
                String detOut = FaultBench.outcome(g, rDet);
                System.out.println("  [verified @ tailSeed=" + firstTailSeedP1 + "] det=" + detOut + ", control=" + ctrlOut + ", decisions=" + rDet.decisions);
                System.out.println("  [activatedAt] " + rDet.activatedAt);
                System.out.println("  [director.stats] " + (rDet.director == null ? null : rDet.director.stats()));
                System.out.println("  [parts.dump]");
                if (rDet.parts != null) rDet.parts.dump(System.out);
                System.out.println("  [schedule text]\n" + sDet.toText());
            }
            if (!outP1O2.equals("passed"))
            {
                FaultBench.config("control").apply();
                DirectedBurn.Result rCtrl = new DirectedBurn.Result();
                rCtrl.hashDecisions = false;
                rCtrl.schedule = schedP1O2;
                rCtrl.scheduleDirectorSeed = g.directorSeed;
                String ctrlOut = FaultBench.outcome(g, rCtrl);
                FaultBench.config("recover-await-committed").apply();
                System.out.println("  [reconstructed P1 + O2, control] outcome=" + ctrlOut);
            }
        }
        System.exit(0);
    }
}
