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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.test.impl.directed.BenignDirector;
import accord.test.impl.directed.Choice;
import accord.test.impl.directed.CpuTime;
import accord.test.impl.directed.DirectedNetwork.AwaitingReply;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.DirectedTimeouts;
import accord.test.impl.directed.SimulationLimitExceeded;
import accord.test.impl.directed.schedule.Schedule.FaultGenes;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;
import accord.test.impl.directed.schedule.Schedule.Slot;
import accord.topology.Shard;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.DROP;
import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.RUN;

/**
 * The base of the director that enacts a {@link Schedule} (the engine is {@link RoundEngine}, R-interleaving.md): the
 * classification of choices into the schedule's flows ({@link Rounds}, {@link #flowOf}) and the binding of their rounds
 * to genes ({@link #slotOf}); what every decision begins with ({@link #prelude}: the run budget, redraws, starts,
 * yielded local timeouts, crashes and isolation); recoveries' and fetches' starts ({@link Starts}); node faults
 * and heals; and the liveness tail ({@link Tail}), once nothing the engine schedules can proceed: unscheduled
 * messages, clients told or lost, the clock, timeouts of crashed or lost requests, the benign director's liveness
 * actions and, last, local timeouts. The slot parts (early, late, probe, late reply, scatter, slow) remain only as
 * positions that {@link #redraw} redraws (inert genes, kept until the re-baselining: R-simplify.md P1).
 */
public abstract class ScheduleDirector implements DirectedSimulation.Director
{
    private static final Logger logger = LoggerFactory.getLogger(ScheduleDirector.class);

    enum StepKind { START, CRASH, NODE_FAULT, NODE_HEAL, PROGRESS_LOG }

    final class Step
    {
        final SFlow flow;
        final StepKind kind;
        final int slot;
        /** for a heal, its delay: a fraction of RoundEngine#HEAL_EVENTS round events after its fault (0 for other steps) */
        double delay;
        boolean done;

        /** for node faults and heals, the fault, the node it isolated (once resolved), and the fault's heal */
        @Nullable FaultGenes fault;
        @Nullable Id node;
        @Nullable Step heal, ofFault;
        /** for a scheduled progress log run (see {@link Schedule#progressLogSeed}), the key of the entries it runs */
        @Nullable String progressLogKey;

        Step(SFlow flow, StepKind kind, int slot, double delay)
        {
            this.flow = flow;
            this.kind = kind;
            this.slot = slot;
            this.delay = delay;
        }

        @Override
        public String toString()
        {
            if (kind == StepKind.PROGRESS_LOG)
                return kind + "(" + progressLogKey + ")";
            if (flow == null)
                return kind + "(" + (fault == null ? ofFault.fault : fault) + (node == null ? "" : " = " + node) + ")";
            return flow.genes.label() + ':' + kind + (slot >= 0 ? ":" + Schedule.slotName(slot) : "");
        }
    }

    final class SFlow
    {
        final FlowGenes genes;
        final Step start, crash;
        /** the number of auxiliary rounds of each kind the flow has sent */
        final Map<String, Integer> auxKinds = new HashMap<>();
        final Set<Flow> partsFlows = Collections.newSetFromMap(new IdentityHashMap<>());
        final boolean[] begun;
        boolean crashed;
        /** (measurement) for an unplanned Home flow, the origin of the Home run it came from */
        String homeOrigin, homeWhy, homeKnown;
        /** (measurement) whether the crash fired as a dead crash (its slot never sent) */
        boolean crashDead;
        long crashedAt = Long.MAX_VALUE;
        /** the highest slot begun, or -1 */
        int maxBegun = -1;
        /** for recoveries, the ballot index of the transaction's ballot this flow first coordinates at */
        int firstBallot;
        final Set<String> kinds = new HashSet<>();
        /** whether the flow was not planned, but given genes when it appeared (see {@link #unplanned}), and the label it appeared with */
        boolean unplanned;
        @Nullable String unplannedLabel;
        /** for an unplanned flow, the salt of its draws (see {@link Schedule#salts}) */
        long unplannedSalt;
        /**
         * per gene, the kind of step it was bound to once begun (genes are bound to steps in the order they occur),
         * and the latest kind begun (-1 if none)
         */
        final Slot[] stepKind;
        int latestKind = -1;
        /** bound in order: whether the flow's latest step ends it (a CommitInvalidate), so that no later gene can begin */
        boolean terminal;
        @Nullable Id startNode;
        int startAttempts;
        /** for recoveries, how far the transaction's coordinator had got when the recovery began, and (if started directly) how it ended (for diagnosis) */
        @Nullable String atStart, outcome;
        /** for recoveries, the start node's relation to the transaction when the recovery began (for diagnosis: see {@link Starts#startRelation}) */
        @Nullable String startRelation;
        /** for recoveries placed by role (see {@link Starts#placeNode}), the role and whether it was void when last resolved */
        @Nullable String placeOutcome;
        /** for recoveries placed by role: what the start node knew of X when last resolved (see {@link Schedule.StartKnowledge}) */
        @Nullable Schedule.StartKnowledge knowledge;
        /** for recoveries, once started: the entry point, explicit or resolved from their quantile (else null: PrepareRecovery) */
        @Nullable Schedule.Entry entry;
        /** for direct Invalidate starts: "home" or "other", and the number of X's shards */
        @Nullable String invalidateShard;

        /** @return whether the recovery starts (or started) through MaybeRecover */
        boolean isMaybe()
        {
            return (entry != null ? entry : genes.entryPoint) == Schedule.Entry.MAYBE_RECOVER;
        }

        /** @return the recovery's entry point, if not MaybeRecover */
        Schedule.RecoveryStart via()
        {
            Schedule.Entry entry = this.entry != null ? this.entry : genes.entryPoint;
            if (entry == null) return Schedule.RecoveryStart.PREPARE;
            switch (entry)
            {
                default: return Schedule.RecoveryStart.PREPARE;
                case RECOVER: return Schedule.RecoveryStart.RECOVER;
                case INVALIDATE: return Schedule.RecoveryStart.INVALIDATE;
            }
        }

        SFlow(FlowGenes genes)
        {
            this.genes = genes;
            int slots = genes.slots;
            this.start = new Step(this, StepKind.START, -1, 0);
            this.crash = genes.crashAfter < 0 ? null : new Step(this, StepKind.CRASH, -1, 0);
            this.begun = new boolean[slots];
            this.stepKind = new Slot[slots];
        }

        boolean isSkipped(int slot)
        {
            if (crashed || slot < maxBegun)
                return true;
            // (bound in order: a gene past as many further steps as kinds remain after the latest can never begin)
            // (and after an invalidation's commit, nothing follows)
            return latestKind >= 0 && (terminal || slot - maxBegun > Slot.APPLY.ordinal() - latestKind);
        }

        /** @return the kind of the gene's step: the kind it was bound to once begun (else null) */
        @Nullable Slot kindOf(int slot)
        {
            return stepKind[slot];
        }

    }

    public final Schedule schedule;
    final ScheduleContext context;
    final Rounds parts;
    /** under {@link Schedule.SourceChoice#SORTER}, the run's sources (see {@link Sources}) */
    public @Nullable Sources sources;
    /** the director's own choices (e.g. the order of a part's messages); replaced if the run's suffix is redrawn (see {@link #redrawAt}) */
    RandomSource random;
    BenignDirector benign;
    /**
     * the calls from which the rest of the run is redrawn ({@link #redraw}) with the given seeds, in order: at the
     * first decision at or after each, so that runs sharing a prefix (the decisions before it) continue differently
     */
    public final java.util.TreeMap<Long, Long> redraws = new java.util.TreeMap<>();
    /** if set, told of each call to the director (once per call, before it decides), e.g. to record the run's states */
    public @Nullable java.util.function.LongConsumer onDecide;
    /** whether to count the unscheduled messages delivered by their flow's kind and round (for {@code Inventory}) */
    public static boolean countUnscheduled = Boolean.getBoolean("accord.directed.countUnscheduled");
    private long lastCall = -1;

    final List<SFlow> flows = new ArrayList<>();

    /** (measurement) per planned flow's label, the parts flows it began (empty if it began none) */
    public Map<String, List<Flow>> plannedPartsFlows()
    {
        Map<String, List<Flow>> out = new HashMap<>();
        for (SFlow flow : flows) out.put(flow.genes.label(), new ArrayList<>(flow.partsFlows));
        return out;
    }
    final SFlow[] coordinators;
    final List<List<SFlow>> recoveries = new ArrayList<>();
    /** per transaction, its Waiting fetches (at most one, unless the schedule is extracted or hand-written), in order */
    final List<List<SFlow>> waiting = new ArrayList<>();
    final Map<Flow, SFlow> byPartsFlow = new IdentityHashMap<>();
    final Map<Round, Integer> slotOfRound = new IdentityHashMap<>();

    /** the local timeouts to fire (see {@link FlowGenes#localTimeouts}), as they are registered, with their flows */
    final Map<DirectedTimeouts.LocalTimeout, SFlow> localTimeoutsToFire = new IdentityHashMap<>();
    /** the local timeouts considered, and per flow and class the number registered */
    final Set<DirectedTimeouts.LocalTimeout> localTimeoutsSeen = Collections.newSetFromMap(new IdentityHashMap<>());
    final Map<String, Integer> localTimeoutCounts = new HashMap<>();

    /** starts taken, whose flows {@link Rounds} begins when the decision is applied */
    final Map<Choice, SFlow> pendingStarts = new IdentityHashMap<>();
    /**
     * slow replies (see {@link Schedule#slow}): the requests considered, and of those to be slow the part at which the
     * reply is reported slow (until it is), and the part at which the reply is delivered
     */

    /** the node faults and heals of the schedule */
    final List<Step> faults = new ArrayList<>();
    /** the nodes isolated, and the call at which each was */
    final Map<Id, Long> isolated = new TreeMap<>();
    /**
     * if set, told of events at a node that no message reports (see {@code ArrivalFeatures}): a flow crashing at its
     * node ({@code T<op>.<c|r<k>|x>:CRASH}), and a node isolated or healed ({@code ISOLATED}, {@code HEALED})
     */
    public @Nullable java.util.function.BiConsumer<Id, String> localEvents;
    /** requests (sender, message id) whose request or reply was lost to isolation: their awaited replies must time out */
    final Set<Long> lost = new HashSet<>();
    /**
     * (measurement, R-gaps.md 6) the source of each awaited reply's loss (its request or reply dropped), by request
     * key, recorded at every drop whatever the options; and the timeouts and leftover awaitings counted by it (in
     * {@link #stats} only, not the features)
     */
    final Map<Long, String> lossSource = new HashMap<>();
    final Map<String, Integer> timeoutSources = new TreeMap<>();
    /** (measurement) the latest decision's choices: the awaitings left at the end of the run */
    @Nullable Choices lastChoices;
    /** the cluster's nodes, in order (for the fault target ANY) */
    List<Id> nodes;

    /** counts of what the director did, for reporting (see {@link #stats}) */
    final Map<String, Integer> counts = new TracedCounts(); // (a TreeMap; the explainer's hook, see Tracer)
    /** the liveness tail (see {@link Tail}) */
    final Tail tail = new Tail(this);
    /** recoveries' and fetches' starts (see {@link Starts}) */
    final Starts starts = new Starts(this);
    /** crashes, node faults and local timeouts (see {@link Failures}) */
    final Failures failures = new Failures(this);
    long startCpuNanos = -1;

    public ScheduleDirector(Schedule schedule, ScheduleContext context, Rounds parts, RandomSource random)
    {
        this.schedule = schedule;
        this.context = context;
        this.parts = parts;
        this.random = random;
        this.benign = new BenignDirector(random);
        this.coordinators = new SFlow[context.txnCount()];
        for (int op = 0 ; op < context.txnCount() ; ++op)
        {
            recoveries.add(new ArrayList<>());
            waiting.add(new ArrayList<>());
        }
        for (FlowGenes genes : schedule.flows)
        {
            SFlow flow = new SFlow(genes);
            flows.add(flow);
            switch (genes.type)
            {
                case COORD: coordinators[genes.op] = flow; break;
                case REC: recoveries.get(genes.op).add(flow); break;
                case WAITING: waiting.get(genes.op).add(flow); break;
            }
        }
        for (FaultGenes genes : schedule.faults)
        {
            Step fault = new Step(null, StepKind.NODE_FAULT, -1, 0);
            fault.fault = genes;
            faults.add(fault);
            if (!Double.isNaN(genes.heal))
            {
                Step heal = new Step(null, StepKind.NODE_HEAL, -1, genes.heal);
                heal.ofFault = fault;
                fault.heal = heal;
                faults.add(heal);
            }
        }
        logger.debug("Schedule:{}", schedule);
    }

    public ScheduleContext context()
    {
        return context;
    }

    /**
     * @return counts of the director's decisions by kind, of slots skipped, and of flows crashed
     */
    /**
     * @return a description of what the run had, for diagnosis (e.g. {@code Contrast}: which conditions detecting runs
     *         share that generated runs rarely have): per transaction, whether it is privileged, its coordinator's
     *         membership of its shards (elector, replica), the injected votes, its flows (crashed; slots begun or
     *         skipped; where each recovery began, relative to the coordinators); and the director's stats (crashes,
     *         isolations, late replies, probes, ...) as present or not
     */
    public Set<String> describe()
    {
        Set<String> features = new java.util.TreeSet<>();
        Set<Id> coordinatorNodes = new HashSet<>();
        for (int op = 0 ; op < coordinators.length ; ++op)
            coordinatorNodes.add(context.coordinator(op));
        for (int op = 0 ; op < coordinators.length ; ++op)
        {
            String t = "T" + op + ':';
            TxnId txnId = context.txnId(op);
            Id coordinator = context.coordinator(op);
            if (txnId != null && txnId.hasPrivilegedCoordinator()) features.add(t + "privileged");
            for (Shard shard : context.shards(op))
            {
                features.add(t + (!shard.nodes.contains(coordinator) ? "coord-not-replica" : shard.notInFastPath.contains(coordinator) ? "coord-not-elector" : "coord-elector"));
                features.add(t + "electorate=" + shard.fastPathElectorateSize + '/' + shard.rf);
                for (Id node : shard.nodes)
                {
                    String vote = context.vote(op, node);
                    if (vote == null) continue;
                    features.add(t + "vote:" + vote);
                    if (node.equals(coordinator)) features.add(t + "vote-at-coord:" + vote);
                    else if (coordinatorNodes.contains(node)) features.add(t + "vote-at-other-coord:" + vote);
                    if (shard.notInFastPath.contains(node)) features.add(t + "vote-at-non-elector:" + vote);
                }
            }
        }
        for (SFlow flow : flows)
        {
            String f = flow.genes.label() + ':';
            if (flow.crashed) features.add(f + "crashed");
            if (flow.begun.length > 0)
            {
                // (by kind, as bound by kind: a kind is begun if some gene's step was of it, skipped if the flow passed it)
                Set<Slot> begun = java.util.EnumSet.noneOf(Slot.class);
                for (Slot kind : flow.stepKind) if (kind != null) begun.add(kind);
                for (Slot kind : Slot.values())
                    features.add(f + kind + (begun.contains(kind) ? ":begun" : flow.crashed || kind.ordinal() < flow.latestKind ? ":skipped" : ":not-begun"));
            }
            if (flow.genes.type == FlowType.REC)
            {
                Id at = flow.startNode;
                if (at == null) features.add(f + "not-started");
                else if (at.equals(context.coordinator(flow.genes.op))) features.add(f + "at-own-coord");
                else if (coordinatorNodes.contains(at)) features.add(f + "at-other-coord");
                else features.add(f + "at-non-coord");
            }
        }
        for (String key : counts.keySet())
            features.add("dir:" + key);
        return features;
    }

    public Map<String, Integer> stats()
    {
        Map<String, Integer> stats = new TreeMap<>(counts);
        timeoutSources.forEach((k, v) -> stats.merge(k, v, Integer::sum));
        {
            // (the gap mechanisms on in this run, see Schedule.Options#gapShares)
            boolean g3 = schedule.slowLevelWeights != null, g5 = schedule.cutHeadWeights != null && schedule.cutHeadWeights.length > 7;
            boolean g1 = schedule.replyFateWeights != null, g6 = schedule.timeoutDelayWeights != null;
            if (g3) stats.put("gap G3 on", 1);
            if (g5) stats.put("gap G5 on", 1);
            if (g1) stats.put("gap G1 on", 1);
            if (g6) stats.put("gap G6 on", 1);
            stats.put("gaps on " + ((g3 ? 1 : 0) + (g5 ? 1 : 0) + (g1 ? 1 : 0) + (g6 ? 1 : 0)), 1);
        }
        if (lastChoices != null)
        {
            // (measurement, R-gaps.md 6) the awaitings left at the end, by source; losses whose awaiting went untimed
            Set<Long> left = new HashSet<>();
            for (AwaitingReply awaiting : lastChoices.awaitingReplies)
            {
                left.add(requestKey(awaiting.node(), awaiting.messageId()));
                stats.merge("timeout source " + sourceOf(awaiting, false) + " never", 1, Integer::sum);
            }
            lossSource.forEach((k, v) -> { if (!left.contains(k)) stats.merge("timeout source " + v + " gone", 1, Integer::sum); });
        }
        if (sources != null)
            sources.counts().forEach((k, v) -> stats.merge(k, v, Integer::sum));
        int skipped = 0, total = 0, passed = 0;
        {
            // (measurement: the unplanned Home flows that went on to recover, by the origin of their Home run)
            for (SFlow flow : unplannedFlows)
            {
                if (flow.homeOrigin == null) continue;
                boolean recovered = false;
                for (Round r : parts.rounds)
                    if (flow.partsFlows.contains(r.flow) && r.kind.startsWith("BEGIN_RECOVER")) { recovered = true; break; }
                if (recovered) stats.merge("unplanned HOME recovered from " + flow.homeOrigin, 1, Integer::sum);
                if (recovered && flow.homeOrigin.startsWith("tail")) stats.merge("unplanned HOME recovered from tail why " + flow.homeWhy, 1, Integer::sum);
                if (recovered && flow.homeOrigin.startsWith("tail")) stats.merge("unplanned HOME recovered from tail known " + flow.homeKnown, 1, Integer::sum);
            }
        }
        {
            // (measurement, C-rec-8c's attribution: a node's BeginRecovery of a transaction followed by another of its at a
            //  higher ballot, the earlier heard by a majority of its recipients and deciding nothing at its ballot; by the
            //  two attempts' origins, same parts flow or not, whether the earlier awaited something after its replies,
            //  and whether it or its later rounds timed out (Round.timedOut))
            Map<String, List<Round>> byNode = new java.util.TreeMap<>();
            for (Round r : parts.rounds)
                if (r.kind.startsWith("BEGIN_RECOVER") && Roles.labelOf(r) != null) byNode.computeIfAbsent(Roles.labelOf(r) + "@" + r.flow.node, k -> new ArrayList<>()).add(r);
            stats.merge("rec retry nodes with a BeginRecovery", byNode.size(), Integer::sum);
            for (List<Round> rs : byNode.values())
            {
                for (int i = 0 ; i + 1 < rs.size() ; ++i)
                {
                    Round r1 = rs.get(i), r2 = null;
                    for (int j = i + 1 ; j < rs.size() && r2 == null ; ++j) if (rs.get(j).ballot > r1.ballot) r2 = rs.get(j);
                    if (r2 == null) continue;
                    stats.merge("rec retry pairs", 1, Integer::sum);
                    if (2 * r1.replyDelivered.size() <= r1.sent.size()) continue;
                    stats.merge("rec retry pairs heard by a majority", 1, Integer::sum);
                    boolean decided = false, awaited = false, timedOut = !r1.timedOut.isEmpty();
                    for (Round r : parts.rounds)
                    {
                        if (!java.util.Objects.equals(Roles.labelOf(r), Roles.labelOf(r1)) || r.ballot != r1.ballot || r == r1) continue;
                        if (r.kind.startsWith("ACCEPT") || r.kind.startsWith("NOT_ACCEPT") || r.kind.startsWith("COMMIT") || r.kind.startsWith("STABLE") || r.kind.startsWith("APPLY")) decided = true;
                    }
                    for (Round r : parts.rounds)
                    {
                        if (r.flow != r1.flow || r.sentAt <= r1.sentAt || r.sentAt >= r2.sentAt) continue;
                        if (r.kind.contains("AWAIT") || r.kind.contains("WAIT")) awaited = true;
                        timedOut |= !r.timedOut.isEmpty();
                    }
                    if (decided) continue;
                    stats.merge("rec retry same node " + retryOrigin(r1.flow) + " -> " + retryOrigin(r2.flow) + (r1.flow == r2.flow ? ", same flow" : ", new flow") + (awaited ? ", awaited" : ", no await") + (timedOut ? ", timed out" : ", no timeout"), 1, Integer::sum);
                    stats.merge("rec retry same node", 1, Integer::sum);
                }
            }
        }
        {
            // (measurement: the run's crashed flows, as a distribution)
            int crashedFlows = 0;
            for (SFlow flow : flows) if (flow.crashed) ++crashedFlows;
            stats.merge("crashes in run " + (crashedFlows >= 8 ? "8+" : Integer.toString(crashedFlows)), 1, Integer::sum);
            stats.merge("transactions in run " + context.txnCount(), 1, Integer::sum);
            stats.merge("transactions", context.txnCount(), Integer::sum);
        }
        for (SFlow flow : flows)
        {
            for (int i = 0 ; i < flow.begun.length ; ++i)
            {
                ++total;
                if (flow.begun[i])
                    stats.merge("step " + flow.genes.type + " R" + i + " " + flow.stepKind[i], 1, Integer::sum);
                if (flow.begun[i]) continue;
                ++skipped;
                if (flow.isSkipped(i)) ++passed;
                stats.merge("slot not begun " + flow.genes.type + (flow.crashed ? " crashed" : flow.isSkipped(i) ? " passed" : !flow.start.done && flow.startAttempts == 0 ? " not started" : " pending after " + (flow.latestKind < 0 ? "none" : Slot.values()[flow.latestKind].name())), 1, Integer::sum);
            }
            if (flow.genes.crashAfter >= 0 && !flow.crashed) stats.merge("dead crash", 1, Integer::sum);
            if (flow.genes.type == FlowType.WAITING && !flow.start.done) stats.merge("fetch planned not started", 1, Integer::sum);
            if (flow.crashed) stats.merge("crashed flows", 1, Integer::sum);
            if (flow.genes.crashAfter >= 0)
            {
                // (measurement: crashes by where the generator drew them, and how they fired)
                String of = flow.genes.type + (flow.unplanned ? " unplanned" : flow.genes.type == FlowType.REC ? Integer.toString(flow.genes.index) : "");
                String how = !flow.crashed ? "not fired" : flow.crashDead ? "dead" : "at its slot";
                stats.merge("crash origin " + flow.genes.crashSource + " " + of + ": " + how, 1, Integer::sum);
            }
            if (flow.genes.type == FlowType.REC && !flow.start.done && flow.startAttempts == 0) stats.merge("recoveries not begun", 1, Integer::sum);
            if (flow.invalidateShard != null) stats.merge("invalidate shard " + flow.invalidateShard, 1, Integer::sum);
            if (flow.genes.type == FlowType.REC && flow.startRelation != null)
            {
                String via = flow.isMaybe() ? "MAYBE" : String.valueOf(flow.via());
                stats.merge("rec start at " + flow.startRelation, 1, Integer::sum);
                if (flow.placeOutcome != null)
                {
                    stats.merge("rec place " + flow.placeOutcome, 1, Integer::sum);
                    stats.merge("rec place " + flow.placeOutcome + " via " + via + " at " + flow.startRelation, 1, Integer::sum);
                    if (flow.firstBallot != 0) stats.merge("rec place ballot " + flow.placeOutcome.replace(" noY", ""), 1, Integer::sum);
                    if (flow.knowledge != null) stats.merge("rec entry " + flow.knowledge + " " + via, 1, Integer::sum);
                }
                if (flow.firstBallot != 0)
                {
                    stats.merge("rec ballot at " + flow.startRelation, 1, Integer::sum);
                    stats.merge("rec ballot at " + flow.startRelation + " via " + via, 1, Integer::sum);
                }
            }
            if (flow.genes.type == FlowType.REC && flow.startAttempts > 0 && flow.firstBallot == 0)
            {
                // a recovery begun that never took a ballot: why (see Track A2)
                stats.merge("rec no ballot attempts=" + flow.startAttempts + (flow.start.done ? " done" : ""), 1, Integer::sum);
                stats.merge("rec no ballot coord at start=" + flow.atStart, 1, Integer::sum);
                stats.merge("rec no ballot end " + (context.isComplete(flow.genes.op) ? "complete" : "incomplete"), 1, Integer::sum);
                stats.merge("rec no ballot outcome " + flow.outcome, 1, Integer::sum);
                Set<String> sent = new java.util.TreeSet<>();
                for (Round r : parts.rounds) if (flow.partsFlows.contains(r.flow)) sent.add(r.kind.replaceAll("#\\d+$", ""));
                for (String kind : sent) stats.merge("rec no ballot sent " + kind, 1, Integer::sum);
                if (sent.isEmpty()) stats.merge("rec no ballot sent nothing", 1, Integer::sum);
            }
            if (flow.genes.type == FlowType.REC && !flow.crashed && flow.latestKind == Slot.ACCEPT.ordinal())
            {
                // a recovery that proposed and never committed (at its first ballot): why (see Track A2)
                Set<String> later = new java.util.TreeSet<>();
                for (Round r : parts.rounds)
                    if (flow.partsFlows.contains(r.flow) && r.ballot != flow.firstBallot) later.add((r.ballot > flow.firstBallot ? "later ballot " : "other ballot ") + r.kind.replaceAll("#\\d+$", ""));
                for (String k : later) stats.merge("rec proposed sent " + k, 1, Integer::sum);
                if (later.isEmpty()) stats.merge("rec proposed sent nothing at other ballots", 1, Integer::sum);
                String others = "";
                SFlow coord = coordinators[flow.genes.op];
                if (coord != null && coord.latestKind >= Slot.COMMIT.ordinal()) others += " coord";
                for (SFlow rec : recoveries.get(flow.genes.op))
                    if (rec != flow && rec.latestKind >= Slot.COMMIT.ordinal()) others += " " + rec.genes.label().replaceAll("^T\\d+\\.", "");
                stats.merge("rec proposed committed by" + (others.isEmpty() ? " none" : others), 1, Integer::sum);
                stats.merge("rec proposed end " + (context.isComplete(flow.genes.op) ? "complete" : "incomplete"), 1, Integer::sum);
            }
        }
        int unresolved = 0;
        for (Step fault : faults)
            if (fault.kind == StepKind.NODE_FAULT && !fault.done) ++unresolved;
        if (!faults.isEmpty())
            stats.put("faults not resolved", unresolved);
        for (SFlow flow : unplannedFlows)
            for (int i = 0 ; i < flow.begun.length ; ++i)
                if (flow.begun[i]) stats.merge("unplanned slots begun", 1, Integer::sum);
        stats.put("slots", total);
        stats.put("slots not begun", skipped);
        // (of those, the slots the flow passed, or could no longer begin, or crashed before)
        stats.put("slots skipped", passed);
        return stats;
    }

    /*
     * Classification
     */

    /** @return a start node the relation gene requires for a recovery (RoundEngine, R57), or null */
    @Nullable Id relationStart(SFlow flow)
    {
        return null;
    }

    @Nullable SFlow flowOf(Flow flow)
    {
        SFlow scheduled = byPartsFlow.get(flow);
        if (scheduled != null)
            return scheduled;
        if (flow.kind == Flow.Kind.COORD && flow.txn != null)
        {
            int op = opOf(flow.txn);
            if (op >= 0 && coordinators[op] != null)
            {
                byPartsFlow.put(flow, coordinators[op]);
                return coordinators[op];
            }
        }
        if (schedule.unplannedSeed != 0 && flow.txn != null && (flow.kind == Flow.Kind.HOME || flow.kind == Flow.Kind.WAITING || flow.kind == Flow.Kind.CLIENT_POLL))
        {
            int op = opOf(flow.txn);
            if (op >= 0)
                return unplanned(flow, op);
        }
        return null;
    }


    /** the flows the schedule did not plan, given genes when they first appeared (see {@link Schedule#unplannedSeed}) */
    final List<SFlow> unplannedFlows = new ArrayList<>();

    /**
     * Give a flow the schedule did not plan (an unplanned recovery or Waiting fetch begun by a progress log, a client's
     * polls) genes of its own, when it first appears (PLAN.md Track A3): drawn as the generator draws a recovery's (for a
     * Home flow) or a Waiting fetch's, from a stream of its own keyed by the schedule's {@link Schedule#unplannedSeed} and
     * the flow's stable label (so reproducible, and drawing nothing from other streams), its chain after the schedule's
     * frontier. Its rounds then occupy its genes and interleave by priority like any other's; its auxiliary rounds
     * (e.g. polls, CheckStatus, Await) take positions of their own (see {@link #auxPart})
     */
    private SFlow unplanned(Flow flow, int op)
    {
        String label = flow.label(Integer.MAX_VALUE);
        long salt = schedule.salt("unplanned:T" + op + "." + flow.kind);
        FlowType type = flow.kind == Flow.Kind.HOME ? FlowType.REC : FlowType.WAITING;
        FlowGenes genes = Schedule.flow(op, type, UNPLANNED_INDEX + unplannedFlows.size());
        SFlow unplanned = new SFlow(genes);
        unplanned.unplanned = true;
        unplanned.unplannedLabel = label;
        unplanned.unplannedSalt = salt;
        unplanned.start.done = true;
        unplanned.startAttempts = 1;
        unplanned.startNode = flow.node;
        unplanned.partsFlows.add(flow);
        unplannedFlows.add(unplanned);
        byPartsFlow.put(flow, unplanned);
        counts.merge("unplanned flow " + flow.kind, 1, Integer::sum);
        if (flow.kind == Flow.Kind.HOME)
        {
            unplanned.homeOrigin = homeOrigin.getOrDefault(flow.node + ":" + op, "other");
            unplanned.homeWhy = homeWhy.get(flow.node + ":" + op);
            unplanned.homeKnown = homeKnown.get(flow.node + ":" + op);
            counts.merge("unplanned flow HOME from " + unplanned.homeOrigin, 1, Integer::sum);
        }
        return unplanned;
    }

    /** per key of progress log entries (see {@link #progressLogPart}), its scheduled run not yet taken, and the number taken */
    final Map<String, Step> progressLogParts = new HashMap<>();

    /**
     * under homeRuns=GENES (R-tail.md P2): per planned transaction, {next scheduled Home run's slot on {@code
     * homeClock}, or -1 if not drawn, or Long.MAX_VALUE once its scheduled runs ended; the number planned so far}
     */
    final Map<Integer, long[]> homeGenes = new HashMap<>();
    /** (measurement) the origin of the latest Home run at a node of a transaction ("node:op"): scheduled or tail */
    final Map<String, String> homeOrigin = new HashMap<>();
    /** (measurement) a parts flow's origin for the retry attribution: a planned flow's type, an unplanned Home run's origin, else the flow's kind */
    private String retryOrigin(Flow flow)
    {
        SFlow f = byPartsFlow.get(flow);
        if (f == null) return flow.kind.name();
        if (!f.unplanned) return "planned " + f.genes.type;
        return f.homeOrigin != null ? "HOME " + f.homeOrigin : "unplanned " + flow.kind;
    }

    /** (measurement) why the tail ran the latest Home run at a node of a transaction ("node:op"; see Tail#homeWhy) */
    final Map<String, String> homeWhy = new HashMap<>();
    /** (measurement) what the replicas knew of the transaction as the tail ran its latest Home run at a node ("node:op"; see Tail#homeKnown) */
    final Map<String, String> homeKnown = new HashMap<>();

    /** @return whether op's scheduled Home runs are pending (drawn and not ended; homeRuns=GENES) */
    boolean homePending(int op)
    {
        long[] g = homeGenes.get(op);
        return g != null && g[0] != Long.MAX_VALUE;
    }

    /** unplanned flows' indices (so that their labels are not those of planned flows) */
    static final int UNPLANNED_INDEX = 100;

    /** (measurement) @return whether op's original coordinator crashed, and if so the call it crashed at; else -1 */
    public long coordinatorCrashedAt(int op)
    {
        SFlow flow = op < 0 || op >= coordinators.length ? null : coordinators[op];
        return flow == null || !flow.crashed ? -1 : flow.crashedAt;
    }

    /** (measurement) a transaction's original coordinator's crash, against its PreAccept: not crashed, PA dropped, PA sent, later, or unknown */
    public String coordinatorCrashNote(accord.primitives.TxnId txnId)
    {
        int op = -1;
        for (int i = 0 ; i < context.txnCount() ; ++i)
            if (txnId.equals(context.txnId(i))) { op = i; break; }
        if (op < 0) return "unknown";
        SFlow flow = coordinators[op];
        if (flow == null) return "no planned coordinator";
        if (!flow.crashed) return "not crashed";
        Round pa = null;
        for (Round r : parts.rounds)
            if (r.flow.kind == Flow.Kind.COORD && "PRE_ACCEPT".equals(r.kind) && r.ballot == 0 && ("T" + op).equals(Roles.labelOf(r))) { pa = r; break; }
        if (pa == null) return "crashed before its PreAccept";
        return flow.crashedAt <= pa.sentAt ? "crashed at its PreAccept (dropped)" : flow.crashedAt == pa.sentAt + 1 ? "crashed at its PreAccept (sent)" : "crashed after its PreAccept was sent (slot " + flow.genes.crashAfter + ")";
    }

    /** the original coordinators of op and of every other issued transaction sharing a key with it */
    Set<Id> keySharingCoordinators(int op)
    {
        int[] own = context.keys(op);
        Set<Id> coords = new java.util.HashSet<>();
        coords.add(context.coordinator(op));
        for (int y = 0 ; y < context.txnCount() ; ++y)
            if (y != op && context.txnId(y) != null && (own == null || RoundEngine.Anchor.sharesKey(own, context.keys(y)))) coords.add(context.coordinator(y));
        return coords;
    }

    /** the planned operation whose TxnId this is, or -1 */
    int opOfTxnId(accord.primitives.TxnId txnId)
    {
        for (int op = 0 ; op < context.txnCount() ; ++op)
            if (txnId.equals(context.txnId(op))) return op;
        return -1;
    }

    int opOf(String label)
    {
        if (label.length() < 2 || label.charAt(0) != 'T')
            return -1;
        try
        {
            int op = Integer.parseInt(label.substring(1));
            return op < coordinators.length ? op : -1;
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }

    static @Nullable Slot slotOf(FlowType type, String kind)
    {
        switch (kind)
        {
            case "PRE_ACCEPT": return type == FlowType.COORD ? Slot.FIRST : null;
            case "BEGIN_RECOVER": return type == FlowType.REC ? Slot.FIRST : null;
            case "ACCEPT": case "NOT_ACCEPT": return type == FlowType.WAITING ? null : Slot.ACCEPT;
            case "COMMIT": case "COMMIT_INVALIDATE": case "STABLE_THEN_READ": case "READ": return type == FlowType.WAITING ? null : Slot.COMMIT;
            case "APPLY": case "APPLY_THEN_WAIT_UNTIL_APPLIED": return type == FlowType.WAITING ? null : Slot.APPLY;
            default: return null;
        }
    }

    /**
     * @return the slot (gene) the round occupies, or -1 if it is auxiliary: a round occupies a slot if it is the first
     *         of its kind the flow sends for its own transaction (for a recovery, at its first ballot), and its slot
     *         kind is not before the latest the flow has begun. Genes are bound in the order steps occur: it is the latest
     *         gene begun if of the same kind, else the next gene (binding by kind was retired, R-simplify.md P8)
     */
    int slotOf(SFlow flow, Round round)
    {
        Integer cached = slotOfRound.get(round);
        if (cached != null)
            return cached;

        {
            // the flow's rounds sent before this one bind first, so that steps take genes in the order they were sent,
            // not the order their messages are first seen (e.g. a coordinator's Commit and Apply, sent in one decision
            // when it reads and executes locally)
            for (Round earlier : parts.rounds)
            {
                if (earlier == round) break;
                if (!slotOfRound.containsKey(earlier) && flowOf(earlier.flow) == flow)
                    slotOfRound.put(earlier, bind(flow, earlier));
            }
        }
        int slot = bind(flow, round);
        slotOfRound.put(round, slot);
        return slot;
    }

    private int bind(SFlow flow, Round round)
    {
        int slot = -1;
        Slot kind = slotOf(flow.genes.type, round.kind);
        // (a directly started invalidation's BeginInvalidation is its first step, as a recovery's BeginRecovery is; for
        // other recoveries it stays auxiliary, as before)
        if (kind == null && flow.genes.type == FlowType.REC && flow.via() == Schedule.RecoveryStart.INVALIDATE && !flow.isMaybe() && round.kind.equals("BEGIN_INVALIDATE"))
            kind = Slot.FIRST;
        boolean ownBallot = flow.genes.type == FlowType.REC ? round.ballot > 0 && (flow.firstBallot == 0 || round.ballot == flow.firstBallot) : round.ballot == 0;
        // (bound in order, a recovery's rounds that carry no ballot, once it has one, are its own: e.g. its CommitInvalidate,
        // or the Apply with which it persists an outcome it found; bound by kind they were auxiliary, which is kept as it was)
        if (flow.genes.type == FlowType.REC && round.ballot == 0 && flow.firstBallot > 0)
            ownBallot = true;
        if (kind != null && round.txn == null && round.occurrence == 1 && ownBallot && flow.kinds.add(round.kind))
        {
            if (flow.genes.type == FlowType.REC && flow.firstBallot == 0)
                flow.firstBallot = round.ballot;
            if (kind.ordinal() == flow.latestKind)
                slot = flow.maxBegun;
            else if (kind.ordinal() > flow.latestKind && flow.maxBegun + 1 < flow.begun.length)
                slot = flow.maxBegun + 1;
            if (slot >= 0 && !flow.isSkipped(slot))
            {
                flow.begun[slot] = true;
                flow.stepKind[slot] = kind;
                if (round.kind.equals("COMMIT_INVALIDATE")) flow.terminal = true;
                flow.latestKind = Math.max(flow.latestKind, kind.ordinal());
                flow.maxBegun = Math.max(flow.maxBegun, slot);
                flow.auxKinds.clear();
            }
            else
            {
                // the flow has passed this slot (or crashed): the round rides with the flow
                slot = -1;
            }
        }
        return slot;
    }

    static long mix(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    static long requestKey(Id from, long messageId)
    {
        return ((long) from.id << 40) ^ messageId;
    }

    /**
     * the part of each message classified (other than clients' submissions), once it has one: a message's part, once
     * found, does not change (its round's slot, cut, order, probe and late reply are fixed when it is first classified,
     * and a reply's slow part is planned before the reply is sent), so it is classified once, not at every decision
     */
    final Map<InFlight, Step> partOfMessage = new IdentityHashMap<>();

    /** the number of auxiliary rounds of one kind a flow may send, without otherwise progressing, before they are throttled */
    static final int MAX_REPEATS = 8;

    /*
     * Decisions
     */



    /** see {@link Failures#shouldYieldOnTimeout} */
    @Override
    public boolean shouldYieldOnTimeout(DirectedTimeouts.LocalTimeout timeout)
    {
        return failures.shouldYieldOnTimeout(timeout);
    }

    /** decide afresh after a change of state (the engine: {@link RoundEngine}) */
    protected abstract @Nullable Decision redecide(DirectedSimulation simulation, Choices choices);

    /**
     * what every decision begins with, whatever the delivery model: the run budget, redraws, start bookkeeping,
     * yielded local timeouts, and the enforcement of crashes and isolation
     * @return a decision these require, or null
     */
    protected @Nullable Decision prelude(DirectedSimulation simulation, Choices choices)
    {
        checkRunBudget(simulation, choices);
        long call = simulation.calls();
        while (!redraws.isEmpty() && call >= redraws.firstKey())
            redraw(new accord.utils.DefaultRandom(redraws.pollFirstEntry().getValue()));
        if (onDecide != null && call != lastCall)
        {
            lastCall = call;
            onDecide.accept(call);
        }
        if (nodes == null)
            nodes = new ArrayList<>(new java.util.TreeSet<>(simulation.nodes().keySet()));
        this.simulation = simulation;
        lastChoices = choices;
        if (schedule.crashEndsCoordination)
        {
            // (a crashed coordinator's node may register further coordinations of the transaction, e.g. from local work)
            for (SFlow coord : coordinators)
                if (coord != null && coord.crashed) failures.endCoordination(coord);
        }
        for (Map.Entry<Choice, SFlow> e : pendingStarts.entrySet())
        {
            Flow begun = parts.flowBegunBy(e.getKey());
            if (begun != null)
            {
                e.getValue().partsFlows.add(begun);
                byPartsFlow.put(begun, e.getValue());
            }
        }
        pendingStarts.clear();
        for (SFlow flow : flows)
            starts.updateStart(flow);

        // fire a local timeout the schedule yielded on (its flow continues the scheduled flow)
        for (DirectedTimeouts.LocalTimeout timeout : choices.timeouts)
        {
            SFlow flow = localTimeoutsToFire.remove(timeout);
            if (flow != null && !isolated.containsKey(timeout.node()))
            {
                pendingStarts.put(timeout, flow);
                return count(Decision.of(timeout, FIRE, "schedule local timeout"));
            }
        }

        if (crashes == 0)
        {
            // no flow has crashed, so no message is dropped for a crash; but classify the flows of messages not yet
            // classified, in the order of the messages (as the check below does), so that unplanned flows are given
            // genes in the same order (see unplanned); a message already classified has its flow
            for (InFlight message : choices.messages)
            {
                if (message.isFromClient() || partOfMessage.containsKey(message)) continue;
                Round round = parts.round(message);
                if (round != null) flowOf(round.flow);
            }
        }
        // enforce crashes: a crashed flow sends nothing further, and hears nothing
        for (InFlight message : crashes == 0 ? java.util.Collections.<InFlight>emptyList() : choices.messages)
        {
            Round round = message.isFromClient() ? null : parts.round(message);
            SFlow flow = round == null ? null : flowOf(round.flow);
            if (flow == null || !flow.crashed)
                continue;
            Long sentAt = round.sent.get(message.dst());
            if (message.isReply() || (sentAt != null && sentAt >= flow.crashedAt))
                return count(Decision.of(message, DROP, "crashed"));
        }
        // enforce isolation: an isolated node sends nothing (its messages sent before it was isolated remain in flight)
        if (!isolated.isEmpty())
        {
            for (InFlight message : choices.messages)
            {
                Long at = message.isFromClient() ? null : isolated.get(message.src());
                Long sentAt = at == null ? null : sentAt(message);
                if (sentAt == null || sentAt < at)
                    continue;
                // lost: a request's sender (the isolated node) awaits its reply for as long as it is isolated, and a
                // reply's recipient times out once nothing else can proceed
                if (message.isReply())
                    lost.add(requestKey(message.dst(), message.requestId()));
                else if (message.awaiting() != null)
                    lost.add(requestKey(message.src(), message.requestId()));
                return count(Decision.of(message, DROP, "isolated sender"));
            }
        }

        return null;
    }

    /**
     * Deliver a message, unless its recipient is isolated: then the request fails at once (as a connection would be
     * refused), or is dropped if nothing awaits its reply
     */
    Decision deliver(InFlight message, String category, @Nullable Step part)
    {
        if (!message.isFromClient() && isolated.containsKey(message.dst()))
        {
            boolean fail = !message.isReply() && message.permits(FAIL);
            if (message.isReply())
                lost.add(requestKey(message.dst(), message.requestId()));
            return Decision.of(message, fail ? FAIL : DROP, category + " isolated " + (fail ? "fail" : "drop"), part == null ? "" : part);
        }
        return part == null ? Decision.of(message, DELIVER, category) : Decision.of(message, DELIVER, category, part);
    }

    /** @return the call at which the message was sent, if known */
    private @Nullable Long sentAt(InFlight message)
    {
        Round round = parts.round(message);
        if (round == null)
            return null;
        return message.isReply() ? round.replied.get(message.src()) : round.sent.get(message.dst());
    }

    static final int MAX_START_ATTEMPTS = 4;

    /** the simulation of the current decision */
    @Nullable DirectedSimulation simulation;

    /** the number of the schedule's flows crashed (while none has, no message need be checked for a crash) */
    int crashes;

    /** take the configuration genes' counts into this director's stats (see {@link ScheduleConfig}) */
    public void attach(ScheduleConfig config)
    {
        config.attach(counts);
    }

    private static double unit(long hash)
    {
        return (hash >>> 11) * 0x1.0p-53;
    }

    /**
     * Redraw the rest of the run: the director's own choices from {@code random} (since the re-baselining, R-simplify.md
     * P1, nothing of the schedule is positional: its genes are keyed, so they stay)
     */
    void redraw(RandomSource random)
    {
        this.random = random;
        this.benign = new BenignDirector(random);
        counts.merge("redrawn", 1, Integer::sum);
    }

    /** (measurement) the category of the latest decision counted: whether a callback ran in the liveness tail */
    @Nullable String lastCategory;

    /** @return whether the latest decision counted was a liveness-tail one (the tail's, the drain, an unawaited release) */
    boolean inTail()
    {
        return lastCategory != null && (lastCategory.startsWith("tail ") || lastCategory.startsWith("levels drain") || lastCategory.startsWith("levels release unawaited"));
    }

    Decision count(Decision decision)
    {
        lastCategory = decision.category;
        counts.merge(decision.category, 1, Integer::sum);
        if (decision.verb == DROP && decision.choice instanceof InFlight) noteLoss((InFlight) decision.choice, decision.category);
        else if (decision.verb == Choice.Verb.TIMEOUT && decision.choice instanceof AwaitingReply) noteTimeout((AwaitingReply) decision.choice, decision.category);
        return decision;
    }

    /** @return the key of the request whose awaited reply a message's loss leaves unanswered (its sender's for a request, its recipient's for a reply) */
    static long waitKey(InFlight message)
    {
        return message.isReply() ? requestKey(message.dst(), message.requestId()) : requestKey(message.src(), message.requestId());
    }

    /** (measurement, R-gaps.md 6) a dropped message's source of loss, by its decision's category */
    private void noteLoss(InFlight message, String category)
    {
        if (liveAwaiting(message) == null) return;
        String source;
        switch (category)
        {
            case "levels fate drop": source = "FATE_DROP"; break;
            case "levels reply fate drop": source = "REPLY_DROP"; break;
            case "levels superseded drop": source = "SUPERSEDED"; break;
            case "isolated sender": source = message.isReply() ? "ISOLATED_REPLY" : "ISOLATED_WAITER"; break;
            case "crashed": source = "CRASHED"; break;
            default: source = message.isReply() && category.endsWith(" isolated drop") ? "ISOLATED_WAITER" : "OTHER";
        }
        lossSource.put(waitKey(message), source);
        timeoutSources.merge("timeout source " + source + " lost", 1, Integer::sum);
    }

    /** @return the awaited reply a message's loss would leave unanswered, if it is still awaited (as of the latest decision's choices) */
    @Nullable AwaitingReply liveAwaiting(InFlight message)
    {
        if (lastChoices == null) return null;
        if (!message.isReply())
            return message.awaiting() != null && lastChoices.awaitingReplies.contains(message.awaiting()) ? message.awaiting() : null;
        for (AwaitingReply awaiting : lastChoices.awaitingReplies)
            if (awaiting.messageId() == message.requestId() && awaiting.node().equals(message.dst())) return awaiting;
        return null;
    }

    /** (measurement) the source of an awaited reply's loss, or else CRASHED (its flow crashed) or OTHER */
    private String sourceOf(AwaitingReply awaiting, boolean remove)
    {
        long key = requestKey(awaiting.node(), awaiting.messageId());
        String source = remove ? lossSource.remove(key) : lossSource.get(key);
        if (source != null) return source;
        Round round = awaiting.isClientPoll() ? null : parts.round(awaiting);
        SFlow flow = round == null ? null : flowOf(round.flow);
        return flow != null && flow.crashed ? "CRASHED" : "OTHER";
    }

    /** (measurement, R-gaps.md 6) a timeout of an awaited reply, by its source and what decided it (the tail or levels) */
    private void noteTimeout(AwaitingReply awaiting, String category)
    {
        String source = sourceOf(awaiting, true);
        String by = category.startsWith("levels timeout") ? "levels" : category.startsWith("tail") ? "tail" : "other";
        timeoutSources.merge("timeout source " + source + " by " + by, 1, Integer::sum);
        if (by.equals("levels"))
            timeoutSources.merge("timeout source " + source + " by levels (replica " + (isolated.containsKey(awaiting.to()) ? "isolated)" : "not isolated)"), 1, Integer::sum);
    }

    private void checkRunBudget(DirectedSimulation simulation, Choices choices)
    {
        if (startCpuNanos < 0)
            startCpuNanos = CpuTime.nanos();
        else if ((simulation.calls() & 255) == 0 && CpuTime.nanos() - startCpuNanos > (long) (context.maxRunCpuSeconds() * 1e9))
            throw new SimulationLimitExceeded("Run exceeded " + context.maxRunCpuSeconds() + "s cpu after " + simulation.calls() + " decisions, with " + choices.messages.size() + " messages in flight");
    }
}
