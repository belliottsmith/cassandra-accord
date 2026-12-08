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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.impl.list.ListResult;
import accord.local.Node.Id;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.test.impl.directed.Genome.PlanGenes;
import accord.test.impl.directed.Genome.VoteGenes;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.topology.Shard;
import accord.utils.Invariants;

/**
 * How the coordination of one transaction of a {@link Scenario} should proceed (as described by its {@link PlanGenes}),
 * together with its progress in the current run.
 *
 * A plan may control one phase of the original coordinator's protocol (PreAccept, Accept or Commit), delivering its
 * requests to only a minimal quorum for the {@link Target} (see {@link Quorums}), or fewer ({@link Shape}).
 * Once the quorum is reached the coordinator either continues (any remaining requests are then delivered late),
 * or stops (all its further messages for the transaction are dropped) so that the transaction must be recovered.
 */
public class Plan
{
    public enum Target
    {
        /** a fast path quorum, of fast path electorate replicas */
        FAST,
        /** a slow path quorum, of fast path electorate replicas (sufficient for the medium path) */
        MEDIUM,
        /** a slow path quorum of any replicas */
        SLOW
    }

    public enum Shape
    {
        /** the minimum quorum for the target */
        MINIMAL,
        /** one replica fewer than the minimum quorum */
        ONE_SHY,
        /** a single replica (e.g. only the coordinator's local delivery, or a single remote replica) */
        SINGLE
    }

    public enum SubmitAfter { PREVIOUS_SUBMITTED, PREVIOUS_SETTLED, PREVIOUS_COMPLETE }

    /** how a plan's controlled replica set should relate to the previous conflicting plan's controlled replica set */
    public enum QuorumOverlap
    {
        ANY,
        /** prefer replicas that took part in the previous plan's controlled phase */
        OVERLAPPING,
        /** prefer replicas that did not take part in the previous plan's controlled phase */
        MINIMAL_OVERLAP,
        /** prefer replicas that took no part in any phase of the previous plan (including its coordinator) */
        DISJOINT;

        /** the previous conflicting plan should avoid this plan's coordinator */
        boolean avoidsCoordinator()
        {
            return this == DISJOINT || this == MINIMAL_OVERLAP;
        }
    }

    /** whether a plan's controlled replica set should include or exclude the previous conflicting plan's coordinator */
    public enum CoordinatorOverlap
    {
        ANY,
        INCLUDE_PREV_COORDINATOR,
        EXCLUDE_PREV_COORDINATOR
    }

    /** how a plan's TxnId should be ordered relative to the previous plan's TxnId */
    public enum TxnIdOrder
    {
        /** greater than the previous plan's TxnId */
        INCREASING,
        /** less than the previous plan's TxnId (simulating clock skew across coordinators) */
        INVERTED
    }

    /** when to initiate each additional (competing) recovery, relative to the first */
    public enum RaceTrigger
    {
        /** as soon as the first recovery has begun */
        CONCURRENT,
        /** once every replica the first recovery contacted in its BeginRecovery round has replied */
        AFTER_FIRST_BEGIN,
        /** once the first recovery's Accept round has reached a minimal quorum */
        AFTER_FIRST_ACCEPT
    }

    /** how to order the delivery of a recovery's BeginRecovery requests */
    public enum RecoveryShape
    {
        NONE,
        /** prefer replicas that did not witness the controlled phase (steers toward fast-path rejection) */
        MINIMAL_KNOWLEDGE,
        /** prefer replicas that witnessed the controlled phase (steers toward suspecting the fast path) */
        MAXIMAL_KNOWLEDGE
    }

    /**
     * Where a recovery's BeginRecovery quorum stands relative to the coordinator of the conflicting plan
     * ({@link #conflicting}): recovery infers from a later privileged coordinator's vote, or its absence, differently
     * according to whether that coordinator is in its quorum (e.g. superseding coordinator rejects are inferred only
     * from coordinators outside it), so the singleton intersections of quorums with coordinators matter
     */
    public enum OtherCoordinator
    {
        ANY,
        /** deliver BeginRecovery to the other plan's coordinator before the remaining replicas */
        INCLUDE,
        /** deliver BeginRecovery to the other plan's coordinator only once every other replica has answered */
        AVOID
    }

    /** the role of a stopped coordinator in the recovery of its transaction */
    public enum CoordinatorRole
    {
        /** the coordinator has crashed: recovery messages to it (for this transaction) are dropped */
        EXCLUDED,
        /** the coordinator and any replicas that received its stopping/leaked phase have crashed (or are isolated) */
        EXCLUDED_WITH_LEAKED,
        /** the coordinator replies to recovery requests as any other replica */
        INCLUDED,
        /** the coordinator recovers its own transaction (equivalent to restarting) */
        RECOVERER;

        boolean isExcluded()
        {
            return this == EXCLUDED || this == EXCLUDED_WITH_LEAKED;
        }
    }

    /**
     * The vote a replica gives in the original coordinator's PreAccept round. Replicas ordinarily accept the proposal
     * (executeAt = txnId) unless they have witnessed a conflict with a later timestamp; but a replica's MaxConflicts may
     * legitimately exceed the TxnId without any conflicting transaction (e.g. once pruned, MaxConflicts is raised for
     * whole ranges), and a replica may consider a TxnId expired. So we may choose a replica's vote directly, without
     * constructing a conflicting transaction (see {@link accord.impl.basic.DelayedCommandStores.DelayedCommandStore#unsafeInjectMaxConflict}).
     */
    public enum Vote
    {
        /** propose txnId */
        ACCEPT,
        /** propose a later executeAt, just after txnId (so likely before any later TxnId) */
        BUMP,
        /** propose a later executeAt, after any TxnId likely to be issued in the scenario */
        BUMP_FAR,
        /** reject the TxnId as expired */
        REJECT
    }

    /** the event in another plan's progress that opens a {@link Gate} */
    public enum GateEvent
    {
        /** the other plan's controlled phase has reached its quota (or it has committed, if uncontrolled) */
        SETTLED,
        /** some recovery of the other plan has decided its outcome, i.e. sent its Accept, NotAccept or Commit round */
        RECOVERY_DECIDED,
        /** the other plan's client has received a reply */
        COMPLETE,
        /** some recovery of the other plan has sent BeginRecovery (only with {@link ScenarioOptions#recoveryGateChance}) */
        RECOVERY_BEGUN,
        /**
         * recoveries of the other plan at two distinct ballots have decided its outcome, i.e. a competing recovery
         * has re-proposed it (only with {@link ScenarioOptions#recoveryGateChance})
         */
        RECOVERY_REDECIDED;

        /** the events that the original gates (before recovery gates) are drawn from, in the order drawn */
        static final GateEvent[] ORIGINAL = { SETTLED, RECOVERY_DECIDED, COMPLETE };
        /** the events of another plan's recovery */
        static final GateEvent[] RECOVERY = { RECOVERY_BEGUN, RECOVERY_DECIDED, RECOVERY_REDECIDED };
        /**
         * the events that recovery gates are drawn from: another plan's recovery, or its original progress (so that
         * e.g. an earlier plan's recovery may follow a later plan's partial PreAccept, checkpoint 17)
         */
        static final GateEvent[] RECOVERY_GATES = { SETTLED, RECOVERY_BEGUN, RECOVERY_DECIDED, RECOVERY_REDECIDED };

        boolean isOfRecovery()
        {
            return this == RECOVERY_BEGUN || this == RECOVERY_DECIDED || this == RECOVERY_REDECIDED;
        }
    }

    /**
     * Hold the original coordinator's requests for some phase of one transaction until another transaction has made
     * some progress, so that we may interleave the phases of conflicting transactions deliberately (e.g. so that a
     * recovery may observe a transaction that has been accepted but not yet committed). If the simulation stalls,
     * held messages may be released.
     *
     * A gate on {@link Phase#BEGIN_RECOVERY} instead holds the initiation of the plan's first recovery (or, if
     * {@link #competing}, of its competing recovery), so that the recoveries of two transactions may be interleaved
     * (see {@link ScenarioOptions#recoveryGateChance}).
     */
    static class Gate
    {
        final Phase phase;
        final int other;
        final GateEvent event;
        /** for {@link Phase#BEGIN_RECOVERY}, whether the gate holds the competing (second) recovery rather than the first */
        final boolean competing;

        Gate(Phase phase, int other, GateEvent event)
        {
            this(phase, other, event, false);
        }

        Gate(Phase phase, int other, GateEvent event, boolean competing)
        {
            this.phase = phase;
            this.other = other;
            this.event = event;
            this.competing = competing;
        }

        boolean isRecoveryStart()
        {
            return phase == Phase.BEGIN_RECOVERY;
        }

        @Override
        public String toString()
        {
            return (isRecoveryStart() ? (competing ? "COMPETING_RECOVERY" : "RECOVERY") : phase.toString()) + " after op" + other + ' ' + event;
        }
    }

    /**
     * The progress of a plan, changed only by {@link Scenario}'s transitions:
     * <pre>
     *   PENDING -> SUBMITTED -> SETTLED -> COMPLETE                          (continuing, or uncontrolled)
     *   PENDING -> SUBMITTED -> [LEAKING ->] STOPPED -> RECOVERING -> COMPLETE (stopping)
     * </pre>
     * A stopping plan may also become LEAKING or STOPPED if its client receives a reply before the controlled phase
     * reaches its quota (as the coordinator may complete locally); and a plan's client request may be released
     * (submitted) early, or recovery initiated early, to unstall the simulation.
     */
    public enum Status
    {
        PENDING, SUBMITTED,
        /** the controlled phase has reached its quorum (or for an uncontrolled plan, the transaction has committed) */
        SETTLED,
        /** the controlled phase has reached its quorum, and the coordinator may send a few messages of its next phase before stopping */
        LEAKING,
        /** the coordinator has stopped, and recovery is awaited */
        STOPPED,
        /** recovery has been initiated */
        RECOVERING,
        /** the client has received a response */
        COMPLETE
    }

    /*
     * Configuration (see PlanGenes)
     */

    final int op;
    final int[] keys;
    final boolean isWrite;
    /** for writes, whether the client also reads the keys it writes (so that anomalies are visible to the verifier) */
    final boolean readsWrites;
    /** a write that reads none of its keys (-blind-writes): its values are appended at apply */
    final boolean blindWrite;
    /** the transaction's role in the bank workload ({@code -bank}, Track R Part F; see {@link BankOracle}) */
    final Genome.Bank bank;
    /** an audit held back until every other transaction has its outcome ({@code -bank-final-audit}) */
    final boolean finalAudit;
    /** the phase to control, if any (one of PRE_ACCEPT, ACCEPT, COMMIT) */
    final @Nullable Phase phase;
    final Target target;
    final Shape shape;
    final boolean stop;
    final int recoverAfter;
    final SubmitAfter submitAfter;
    /** if stopping, the number of messages of its next phase the coordinator may send before it stops */
    final int leak;
    /** if recovering, how to order BeginRecovery delivery relative to replicas that witnessed the controlled phase */
    final RecoveryShape recoveryShape;
    /** if recovering, where BeginRecovery's quorum stands relative to the conflicting plan's coordinator */
    final OtherCoordinator otherCoordinator;
    /** the number of (competing) recoveries to initiate */
    final int recoverers;
    final RaceTrigger raceTrigger;
    final CoordinatorRole coordinatorRole;
    /** index (modulo the number of nodes) of the coordinating node, before applying {@link #coordinatorOverlap} */
    final int coordinatorIndex;
    final QuorumOverlap quorumOverlap;
    final CoordinatorOverlap coordinatorOverlap;
    final TxnIdOrder txnIdOrder;
    /** if non-null, the votes of (some of) the transaction's replicas, resolved into {@link #votes} */
    final @Nullable VoteGenes voteGenes;
    final List<Gate> gates;
    /** whether this transaction should lag, if there are lagging replicas */
    final boolean wantsToLag;
    /** the nearest plans before and after this one that share a key with it */
    @Nullable Plan previousConflicting, nextConflicting;

    /*
     * Progress
     */

    /** whether lagging replicas (see {@link Scenario#lagging}) receive this transaction's messages late */
    boolean lags;
    /** the node that will coordinate this transaction (chosen before requests are submitted) */
    Id coordinatorNode;
    TxnId txnId;
    Txn txn;
    /** the shards the transaction's keys belong to */
    List<Shard> shards;
    /** the PreAccept votes we have chosen for (some) replicas; all others vote normally */
    final Map<Id, Vote> votes = new TreeMap<>();
    Status status = Status.PENDING;
    ListResult.Status result;
    /** the phase being controlled; may be later than {@link #phase}, if the coordinator skipped it */
    Phase controlling;
    /** the replicas the controlled phase (and any preceding shaped phases) should reach (see {@link Quorums}) */
    List<Quorums.Quota> quotas, preAcceptQuotas, acceptQuotas;
    /** the number of messages of the next phase leaked by a stopping coordinator */
    int leaked;
    /** replicas that received a leaked or stopping-commit message and are isolated on recovery */
    final Set<Id> isolated = new TreeSet<>();
    /** the nodes we have initiated recovery on */
    final List<Id> recoveringFrom = new ArrayList<>();
    /** recovering nodes whose second Home progress-log pass has already been invoked */
    final Set<Id> continuedRecovery = new TreeSet<>();
    /** the number of decisions taken against the plan to unstall the simulation */
    int forcedRelease;

    Plan(int op, PlanGenes genes)
    {
        this.op = op;
        this.keys = genes.keys;
        this.isWrite = genes.isWrite;
        this.readsWrites = genes.readsWrites;
        this.blindWrite = genes.blind;
        this.bank = genes.bank;
        this.finalAudit = genes.finalAudit;
        this.phase = genes.phase;
        this.target = genes.target;
        this.shape = genes.shape;
        this.stop = genes.stop;
        this.recoverAfter = genes.recoverAfter;
        this.submitAfter = genes.submitAfter;
        this.leak = genes.leak;
        this.recoveryShape = genes.recoveryShape;
        this.otherCoordinator = genes.otherCoordinator;
        this.recoverers = genes.recoverers;
        this.raceTrigger = genes.raceTrigger;
        this.coordinatorRole = genes.coordinatorRole;
        this.coordinatorIndex = genes.coordinator;
        this.quorumOverlap = genes.quorumOverlap;
        this.coordinatorOverlap = genes.coordinatorOverlap;
        this.txnIdOrder = genes.txnIdOrder;
        this.voteGenes = genes.votes;
        this.gates = new ArrayList<>(genes.gates);
        this.wantsToLag = genes.lags;
        this.controlling = phase;
        Invariants.require(!stop || phase != null);
        Invariants.require(shape == Shape.MINIMAL || stop);
    }

    boolean sharesKey(Plan that)
    {
        for (int a : this.keys)
            for (int b : that.keys)
                if (a == b) return true;
        return false;
    }

    /**
     * @return the previous conflicting plan if its transaction has been issued, else the next if its transaction has
     *         been issued, else null
     */
    @Nullable Plan conflicting()
    {
        if (previousConflicting != null && previousConflicting.txnId != null) return previousConflicting;
        if (nextConflicting != null && nextConflicting.txnId != null) return nextConflicting;
        return null;
    }

    boolean hasStopped()
    {
        return status == Status.STOPPED || status == Status.RECOVERING || (stop && status == Status.COMPLETE);
    }

    boolean isStopping()
    {
        return status == Status.LEAKING || status == Status.STOPPED;
    }

    boolean isRacing()
    {
        return status == Status.RECOVERING && recoveringFrom.size() < recoverers;
    }

    boolean isAtLeast(Status status)
    {
        return this.status.compareTo(status) >= 0;
    }

    /**
     * A stopped plan that delivered its PreAccept round to just enough replicas for a recovery quorum to suspect the
     * fast path (see {@link Quorums}). A privileged coordinator must then be excluded from recovery (else recovery
     * rejects the fast path), whereas an unoptimised coordinator in the minority must take part.
     */
    boolean isSuspectMinority()
    {
        return controlling == Phase.PRE_ACCEPT && shape == Shape.SINGLE;
    }

    boolean isMultiShardPreAcceptStop()
    {
        return stop && isSuspectMinority() && shards != null && shards.size() > 1;
    }

    boolean hasAppliedLocally()
    {
        return result == ListResult.Status.Applied;
    }

    /**
     * A stopped plan with a privileged coordinator that reaches a minimal fast quorum in PreAccept, but holds the
     * final PreAcceptOk reply until recovery has contacted the coordinator (so the coordinator replies in
     * PreAcceptedWithVote and promises the recovery ballot before attempting its fast-path commit).
     */
    boolean holdsFinalPreAcceptReply()
    {
        return stop && controlling == Phase.PRE_ACCEPT && shape == Shape.MINIMAL
               && coordinatorRole == CoordinatorRole.INCLUDED && txnId != null && txnId.hasPrivilegedCoordinator();
    }

    /**
     * @return true if the coordinator is excluded from the recovery of its transaction
     */
    boolean excludesCoordinatorFromRecovery()
    {
        return coordinatorRole.isExcluded() || hasAppliedLocally()
               || (controlling == Phase.PRE_ACCEPT && txnId.hasPrivilegedCoordinator() && !holdsFinalPreAcceptReply());
    }

    /**
     * @return true if messages for this (stopped) transaction should not reach {@code node}
     */
    boolean isExcluded(Id node)
    {
        if (!hasStopped() || txnId == null)
            return false;
        if (isSuspectMinority())
            return txnId.hasPrivilegedCoordinator() && txnId.node.equals(node);
        if (txnId.node.equals(node) && (hasAppliedLocally() || (controlling == Phase.PRE_ACCEPT && txnId.hasPrivilegedCoordinator() && !holdsFinalPreAcceptReply())))
            return coordinatorRole != CoordinatorRole.RECOVERER;
        return coordinatorRole.isExcluded() && (txnId.node.equals(node) || isolated.contains(node));
    }

    /**
     * @return the phase of a plan's control (one of PRE_ACCEPT, ACCEPT or COMMIT) that the protocol phase belongs to, if any
     */
    static @Nullable Phase controlPhaseOf(Phase phase)
    {
        switch (phase)
        {
            default: return null;
            case PRE_ACCEPT: return Phase.PRE_ACCEPT;
            case ACCEPT: case NOT_ACCEPT: return Phase.ACCEPT;
            case COMMIT: case READ: return Phase.COMMIT;
        }
    }

    /**
     * @return true if the protocol phase is one the original coordinator may run (so that a stopped coordinator must not)
     */
    static boolean isCoordinationPhase(Phase phase)
    {
        switch (phase)
        {
            default: return false;
            case PRE_ACCEPT: case ACCEPT: case NOT_ACCEPT: case COMMIT: case READ: case APPLY: case COMMIT_INVALIDATE:
                return true;
        }
    }

    @Override
    public String toString()
    {
        return "op" + op + Arrays.toString(keys) + (isWrite ? (readsWrites ? "RW" : blindWrite ? "BW" : "W") : "R") + (bank == Genome.Bank.NONE ? "" : " " + bank) + (finalAudit ? " final" : "") + (lags ? " lags" : "") + (votes.isEmpty() ? "" : " votes " + votes) + (gates.isEmpty() ? "" : " gates " + gates)
               + (phase == null ? " uncontrolled" : " " + controlling + '/' + target + '/' + shape
                                                      + (stop ? " stop" + (leak > 0 ? " leaking " + leak : "") + ", recover after " + recoverAfter + (recoveryShape == RecoveryShape.NONE ? "" : " (" + recoveryShape + ")") + (otherCoordinator == OtherCoordinator.ANY ? "" : " " + otherCoordinator + " other coordinator")
                                                                + " by " + recoverers + (recoverers > 1 ? " " + raceTrigger : "") + " coordinator " + coordinatorRole
                                                                + (recoveringFrom.isEmpty() ? "" : " from " + recoveringFrom)
                                                              : " continue"))
               + " submit after " + submitAfter
               + (txnId == null ? "" : " " + txnId) + ' ' + status + (result == null ? "" : "(" + result + ")")
               + (forcedRelease > 0 ? " (forced " + forcedRelease + ")" : "");
    }
}
