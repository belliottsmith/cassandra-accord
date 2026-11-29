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

package accord.api;

import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.annotation.Nullable;

import accord.local.LoadKeys;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.Routable.Domain;
import accord.primitives.SaveStatus;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.TxnId.FastPath;
import accord.primitives.TxnId.FastPaths;
import accord.primitives.TxnId.MediumPath;
import accord.utils.Invariants;
import accord.utils.TinyEnumSet;
import accord.utils.UnhandledEnum;

import static accord.api.ProtocolModifiers.CleanCfkBefore.SHARD_APPLIED;
import static accord.api.ProtocolModifiers.DependencyElision.IF_DURABLY_COMMITTED;
import static accord.api.ProtocolModifiers.FastExecution.MAY_BYPASS_COMMANDSFORKEY;
import static accord.api.ProtocolModifiers.FastExecution.MAY_BYPASS_SAFESTORE;
import static accord.api.ProtocolModifiers.QuorumEpochIntersections.ChaseFixedPoint.Chase;
import static accord.api.ProtocolModifiers.QuorumEpochIntersections.ChaseFixedPoint.DoNotChase;
import static accord.api.ProtocolModifiers.QuorumEpochIntersections.Include.Owned;
import static accord.api.ProtocolModifiers.QuorumEpochIntersections.Include.Unsynced;
import static accord.api.ProtocolModifiers.SendStableMessages.FOR_READS;
import static accord.api.ProtocolModifiers.SendStableMessages.FOR_READS_OR_NONE_IF_FASTEXEC;
import static accord.api.ProtocolModifiers.SendStableMessages.TO_ALL_REPLICA_EXECUTABLE_ELSE_FOR_READS;
import static accord.local.cfk.CommandsForKey.managesExecution;
import static accord.primitives.Txn.Kind.EphemeralRead;
import static accord.primitives.Txn.Kind.VisibilitySyncPoint;
import static accord.primitives.TxnId.Cardinality.Any;
import static accord.primitives.TxnId.Cardinality.SingleKey;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithoutDeps;
import static accord.utils.Invariants.illegalState;

/**
 * Configure various protocol behaviours. Many of these switches are correctness impacting, and should not be touched.
 */
public class ProtocolModifiers
{
    public enum SendStableMessages
    {
        /**
         * All participating replicas will receive a Stable message once the transaction begins the execution phase.
         * This is potentially expensive and may harm throughput by increasing the number of messages and transaction
         * state updates we need to perform, but it guarantees the fastest forward progress for any particular transaction.
         */
        TO_ALL,

        /**
         * If the transaction is able to be direct executed, send Stable messages to all replicas so that they may do so.
         * Otherwise, behaves as {@link #FOR_READS}.
         */
        TO_ALL_REPLICA_EXECUTABLE_ELSE_FOR_READS,

        /**
         * Thrifty execution. Send a Stable message only to replicas we want to read from, so that they may execute the read.
         * The coordinator may then send the Apply message to all replicas, saving O(n) messages.
         */
        FOR_READS,

        /**
         * Even thriftier: if the read is permitted to fast execute, there is no need to send a Stable message;
         * we can simply perform the read and permit the coordinator to send the Apply message. Otherwise
         * identical to {@link #FOR_READS}
         */
        FOR_READS_OR_NONE_IF_FASTEXEC
    }

    public enum CleanCfkBefore { SHARD_APPLIED, GC }

    public enum DependencyElision { OFF, ALWAYS, IF_DURABLY_COMMITTED, IF_DURABLY_PREAPPLIED }

    public enum AbandonFastPath { IF_ANY_DELAYED_OR_REJECTED, IF_FAST_QUORUM_DELAYED_OR_REJECTED }

    public enum FastExecution { DISABLED, MAY_BYPASS_COMMANDSFORKEY, MAY_BYPASS_SAFESTORE }

    public enum CoordinatorBacklogExecution { DISABLED, ON_RECOVERY, ALWAYS }

    public enum InformOfDurability { NONE, HOME, ALL }

    public enum ReplicaExecution { NONE, BLIND_WRITE, ALL }
    public enum UniqueTimestampOnConflict { STALE, NOW }

    public static class Configure
    {
        private static boolean isConfigured;
        private static synchronized void setConfigured() { isConfigured = true; }
        private static void pre() { if (isConfigured) throw illegalState("Cannot set ProtocolModifiers after the configuration has been first used"); }

        private static RateLimitedLogStatement.Factory rateLimitedLogStatementFactory = new RateLimitedLogStatement.NoLimitFactory();
        public static synchronized void setRateLimitedLogStatementFactory(RateLimitedLogStatement.Factory newFactory) { pre(); rateLimitedLogStatementFactory = newFactory; }

        private static boolean rangeEndInclusive = true;
        public static synchronized void setRangeEndInclusive(boolean newRangeEndInclusive) { pre(); rangeEndInclusive = newRangeEndInclusive; }

        private static FastPaths permittedFastPaths = new FastPaths(FastPath.values());
        public static synchronized void setPermittedFastPaths(FastPaths newPermittedFastPaths) { pre(); permittedFastPaths = newPermittedFastPaths; }

        private static MediumPath defaultMediumPath = MediumPath.TrackStable;
        public static synchronized void setDefaultMediumPath(MediumPath newDefaultMediumPath) { pre(); defaultMediumPath = newDefaultMediumPath; }

        private static boolean permitFastQuorumMediumPath = true;
        public static synchronized void setPermitFastQuorumMediumPath(boolean newPermitFastQuorumMediumPath) { pre(); permitFastQuorumMediumPath = newPermitFastQuorumMediumPath; }

        private static AbandonFastPath abandonFastPath = AbandonFastPath.IF_ANY_DELAYED_OR_REJECTED;
        public static synchronized void setAbandonFastPath(AbandonFastPath newAbandonFastPath) { pre(); abandonFastPath = newAbandonFastPath; }

        private static UniqueTimestampOnConflict uniqueTimestampOnConflict = UniqueTimestampOnConflict.STALE;
        public static synchronized void setUniqueTimestampOnConflict(UniqueTimestampOnConflict newUniqueTimestampOnConflict) { pre();uniqueTimestampOnConflict = newUniqueTimestampOnConflict; }

        private static boolean recoveryAwaitsSupersedingSyncPoints = true;
        public static synchronized void setRecoveryAwaitsSupersedingSyncPoints(boolean newRecoveryAwaitsSupersedingSyncPoints) { pre(); recoveryAwaitsSupersedingSyncPoints = newRecoveryAwaitsSupersedingSyncPoints; }

        private static boolean syncPointsTrackUnstableMediumPathDependencies = false;
        public static synchronized void setSyncPointsTrackUnstableMediumPathDependencies(boolean newSyncPointsTrackUnstableMediumPathDependencies) { pre(); syncPointsTrackUnstableMediumPathDependencies = newSyncPointsTrackUnstableMediumPathDependencies; }

        private static boolean recoverPartialAcceptPhaseIfNoFastPath = false;
        public static synchronized void setRecoverPartialAcceptPhaseIfNoFastPath(boolean newSyncPointsRecoverPartialAcceptPhase) { pre(); recoverPartialAcceptPhaseIfNoFastPath = newSyncPointsRecoverPartialAcceptPhase; }

        private static boolean recoverReads = false;
        public static synchronized void setRecoverReads(boolean newRecoverReads) { pre(); recoverReads = newRecoverReads; }

        private static boolean filterDuplicateDependenciesFromAcceptReply = true;
        public static synchronized void setFilterDuplicateDependenciesFromAcceptReply(boolean newFilterDuplicateDependenciesFromAcceptReply) { pre(); filterDuplicateDependenciesFromAcceptReply = newFilterDuplicateDependenciesFromAcceptReply; }

        private static SendStableMessages sendStableMessages = FOR_READS_OR_NONE_IF_FASTEXEC;
        public static synchronized void setSendStableMessages(SendStableMessages newSendStableMessages) { pre(); sendStableMessages = newSendStableMessages; }

        private static boolean sendMinimal = true;
        public static synchronized void setSendMinimal(boolean newSendMinimal) { pre(); sendMinimal = newSendMinimal; }

        private static boolean permitCoordinatorLocalExecution = true;
        public static synchronized void setPermitCoordinatorLocalExecution(boolean newPermitCoordinatorLocalExecution) { pre(); permitCoordinatorLocalExecution = newPermitCoordinatorLocalExecution; }

        private static boolean permitLocalDelivery = true;
        public static synchronized void setPermitLocalDelivery(boolean newPermitLocalDelivery) { pre(); permitLocalDelivery = newPermitLocalDelivery; }

        private static boolean permitAsyncTasks = true;
        public static synchronized void setPermitAsyncTasks(boolean newPermitAsyncTasks) { pre(); permitAsyncTasks = newPermitAsyncTasks; }

        private static boolean permitAtomicIncrementalTasks = true;
        public static synchronized void setPermitAtomicIncrementalTasks(boolean newPermitAtomicIncrementalTasks) { pre(); permitAtomicIncrementalTasks = newPermitAtomicIncrementalTasks; }

        private static boolean dataStoreRequiresUniqueHlcs = true;
        public static synchronized void setDataStoreRequiresUniqueHlcs(boolean newDataStoreRequiresUniqueHlcs) { pre();dataStoreRequiresUniqueHlcs = newDataStoreRequiresUniqueHlcs; }

        private static int markStaleIfCannotExecute = TinyEnumSet.encode(Txn.Kind.Write);
        public static synchronized void setMarkStaleIfCannotExecute(Txn.Kind ... kinds)
        {
            pre();
            int newMarkStaleIfCannotExecute = TinyEnumSet.encode(kinds);
            Invariants.require(TinyEnumSet.contains(newMarkStaleIfCannotExecute, Txn.Kind.Write));
            markStaleIfCannotExecute = newMarkStaleIfCannotExecute;
        }

        private static int transitiveDependenciesAreVisible = TinyEnumSet.encode(VisibilitySyncPoint);
        public static synchronized void setTransitiveDependenciesAreVisible(Txn.Kind ... kinds)
        {
            pre();
            int newTransitiveDependenciesAreVisible = TinyEnumSet.encode(kinds);
            Invariants.require(TinyEnumSet.contains(newTransitiveDependenciesAreVisible, Txn.Kind.VisibilitySyncPoint));
            transitiveDependenciesAreVisible = newTransitiveDependenciesAreVisible;
        }

        private static CleanCfkBefore cleanCfkBefore = SHARD_APPLIED;
        public static synchronized void setCleanCfkBefore(CleanCfkBefore newCleanCfkBefore) { pre(); cleanCfkBefore = newCleanCfkBefore; }

        private static DependencyElision dependencyElision = IF_DURABLY_COMMITTED;
        public static synchronized void setDependencyElision(DependencyElision newDependencyElision) { pre(); dependencyElision = newDependencyElision; }

        private static boolean visitMaybePruned = true;
        public static synchronized void setVisitMaybePruned(boolean newVisitMaybePruned) { pre(); visitMaybePruned = newVisitMaybePruned; }

        private static InformOfDurability informOfDurability = InformOfDurability.ALL;
        private static int informOfSingleKeyDurabilityIfDepsSizeAtLeast = 16;
        public static synchronized void setInformOfDurability(InformOfDurability newInformOfDurability) { pre(); informOfDurability = newInformOfDurability; }
        public static synchronized void setInformOfSingleKeyDurabilityIfDepsSizeAtLeast(int newInformOfSingleKeyDurabilityIfDepsSizeAtLeast) { pre();informOfSingleKeyDurabilityIfDepsSizeAtLeast = newInformOfSingleKeyDurabilityIfDepsSizeAtLeast; }

        private static FastExecution fastReadExecution = MAY_BYPASS_COMMANDSFORKEY;
        public static synchronized void setFastReadExecution(FastExecution newFastReads) { pre();fastReadExecution = newFastReads; }

        private static boolean fastReadExecMayResendTxn = true;
        public static synchronized void setFastReadExecMayResendTxn(boolean newFastReadExecMayResendTxn) { pre(); fastReadExecMayResendTxn = newFastReadExecMayResendTxn; }

        private static FastExecution fastWriteExecution = MAY_BYPASS_COMMANDSFORKEY;
        public static synchronized void setFastWriteExecution(FastExecution newFastWrites) { pre();fastWriteExecution = newFastWrites; }

        private static boolean dataStoreDetectsFutureReads = false;
        public static synchronized void setDataStoreDetectsFutureReads(boolean newDataStoreDetectsFutureReads) { pre(); dataStoreDetectsFutureReads = newDataStoreDetectsFutureReads; }

        private static CoordinatorBacklogExecution coordinatorBacklogExecution = CoordinatorBacklogExecution.ON_RECOVERY;
        public static synchronized void setCoordinatorBacklogExecution(CoordinatorBacklogExecution newCoordinatorExecuteBacklog) { pre(); coordinatorBacklogExecution = newCoordinatorExecuteBacklog; }

        private static ReplicaExecution replicaExecution = ReplicaExecution.NONE;
        public static synchronized void setReplicaExecution(ReplicaExecution newReplicaExecution) { pre(); replicaExecution = newReplicaExecution; }

        private static float replicaExecuteDistributedPersistChance = 1.0f;
        public static synchronized void setReplicaExecuteDistributedPersistChance(float newChance) { pre(); replicaExecuteDistributedPersistChance = newChance; }

        private static Predicate<? super Txn> permitReplicaExecution = ignore -> true;
        public static synchronized void setPermitReplicaExecution(Predicate<? super Txn> newPredicate) { pre(); permitReplicaExecution = newPredicate; }

        public static void validate()
        {
            Invariants.require(dataStoreDetectsFutureReads || (fastWriteExecution != MAY_BYPASS_SAFESTORE && fastReadExecution != MAY_BYPASS_SAFESTORE), "MAY_BYPASS_SAFESTORE is only permitted when dataStoreDetectsFutureReads");
            Invariants.require(permitCoordinatorLocalExecution || (!permittedFastPaths.contains(PrivilegedCoordinatorWithDeps) && !permittedFastPaths.contains(PrivilegedCoordinatorWithoutDeps)), "Privileged coordinator optimisations require coordinator local execution");
            Invariants.require(Faults.replicaExecution || replicaExecution != ReplicaExecution.ALL || dataStoreDetectsFutureReads, "ReplicaExecution.ALL requires that the data store can detect future reads, as it does not validate the command state after a read, and so the read may race with its own write");
        }
    }

    static
    {
        Configure.validate();
        Configure.setConfigured();
    }

    public static final boolean rangeEndInclusive = Configure.rangeEndInclusive;
    public static boolean isRangeEndInclusive() { return rangeEndInclusive; }
    public static boolean isRangeEndExclusive() { return !rangeEndInclusive; }
    public static boolean isRangeStartInclusive() { return !rangeEndInclusive; }
    public static boolean isRangeStartExclusive() { return rangeEndInclusive; }

    public static final RateLimitedLogStatement.Factory rateLimitedLogStatementFactory = Configure.rateLimitedLogStatementFactory;

    private static final FastPaths permittedFastPaths = Configure.permittedFastPaths;
    public static boolean usePrivilegedCoordinator() { return permittedFastPaths.hasPrivilegedCoordinator(); }
    public static FastPath ensurePermitted(FastPath path) { return path.toPermitted(permittedFastPaths); }

    private static final MediumPath defaultMediumPath = Configure.defaultMediumPath;
    public static MediumPath defaultMediumPath() { return defaultMediumPath; }

    private static final boolean permitFastQuorumMediumPath = Configure.permitFastQuorumMediumPath;
    public static boolean permitFastQuorumMediumPath() { return permitFastQuorumMediumPath; }

    private static final AbandonFastPath abandonFastPath = Configure.abandonFastPath;
    public static AbandonFastPath abandonFastPath() { return abandonFastPath; }

    private static final UniqueTimestampOnConflict UNIQUE_TIMESTAMP_ON_CONFLICT = Configure.uniqueTimestampOnConflict;
    public static UniqueTimestampOnConflict uniqueTimestampOnConflict() { return UNIQUE_TIMESTAMP_ON_CONFLICT; }

    private static final boolean recoveryAwaitsSupersedingSyncPoints = Configure.recoveryAwaitsSupersedingSyncPoints;
    public static boolean recoveryAwaitsSupersedingSyncPoints() { return recoveryAwaitsSupersedingSyncPoints; }

    private static final boolean syncPointsTrackUnstableMediumPathDependencies = Configure.syncPointsTrackUnstableMediumPathDependencies;
    public static boolean syncPointsTrackUnstableMediumPathDependencies() { return syncPointsTrackUnstableMediumPathDependencies; }

    private static final boolean recoverPartialAcceptPhaseIfNoFastPath = Configure.recoverPartialAcceptPhaseIfNoFastPath;
    public static boolean recoverPartialAcceptPhaseIfNoFastPath() { return recoverPartialAcceptPhaseIfNoFastPath; }

    // TODO (expected): make final, but requires some solution to burn test mutating these randomly
    private static boolean recoverReads = Configure.recoverReads;
    public static boolean recoverReads() { return recoverReads; }

    private static final boolean filterDuplicateDependenciesFromAcceptReply = Configure.filterDuplicateDependenciesFromAcceptReply;
    public static boolean filterDuplicateDependenciesFromAcceptReply() { return filterDuplicateDependenciesFromAcceptReply; }

    private static final SendStableMessages sendStableMessages = Configure.sendStableMessages;
    public static boolean sendOnlyReadStableMessages(TxnId txnId) { return sendStableMessages.compareTo(FOR_READS) >= 0 || (sendStableMessages == TO_ALL_REPLICA_EXECUTABLE_ELSE_FOR_READS && !mayExecuteAtReplica(txnId)); }
    public static boolean sendNoStableIfFastExec() { return sendStableMessages == FOR_READS_OR_NONE_IF_FASTEXEC; }

    private static final boolean sendMinimal = Configure.sendMinimal;
    public static boolean sendMinimal() { return sendMinimal; }

    private static final boolean dataStoreRequiresUniqueHlcs = Configure.dataStoreRequiresUniqueHlcs;
    public static boolean dataStoreRequiresUniqueHlcs() { return dataStoreRequiresUniqueHlcs; }

    private static int markStaleIfCannotExecute = Configure.markStaleIfCannotExecute;
    public static boolean markStaleIfCannotExecute(TxnId txnId) { return TinyEnumSet.contains(markStaleIfCannotExecute, txnId.kindOrdinal()); }
    public static boolean markStaleIfCannotExecute(Txn.Kind kind) { return TinyEnumSet.contains(markStaleIfCannotExecute, kind); }

    private static final int transitiveDependenciesAreVisible = Configure.transitiveDependenciesAreVisible;
    public static boolean isTransitiveDependencyVisible(TxnId txnId) { return TinyEnumSet.contains(transitiveDependenciesAreVisible, txnId.kindOrdinal()); }
    public static boolean isTransitiveDependencyVisible(Txn.Kind kind) { return TinyEnumSet.contains(transitiveDependenciesAreVisible, kind); }

    private static final CleanCfkBefore cleanCfkBefore = Configure.cleanCfkBefore;
    public static CleanCfkBefore cleanCfkBefore() { return cleanCfkBefore; }

    private static final DependencyElision dependencyElision = Configure.dependencyElision;
    public static DependencyElision dependencyElision() { return dependencyElision; }

    private static final boolean visitMaybePruned = Configure.visitMaybePruned;
    public static boolean shouldVisitMaybePruned() { return visitMaybePruned; }

    public static boolean isHomeDoneIfNotDurable(SaveStatus saveStatus, TxnId txnId, Timestamp executeAt, @Nullable Txn txn)
    {
        if (txnId.isSystemTxn() || saveStatus.compareTo(SaveStatus.Stable) < 0)
            return false;

        if (executeAt == null || (executeAt != txnId && executeAt.epoch() != txnId.epoch()))
            return false;

        if (saveStatus.compareTo(SaveStatus.PreApplied) >= 0 && informOfSingleKeyDurabilityIfDepsSizeAtLeast > 0 && txnId.is(SingleKey))
            return true;

        // TODO (expected): why do we check txn != null?
        return txn != null && executeAtReplica(txnId, txn);
    }

    private static final InformOfDurability informOfDurability = Configure.informOfDurability;
    // TODO (expected): improve dependency elision, so this (and replicaExecuteDistributedPersistChance) are no longer needed
    private static final int informOfSingleKeyDurabilityIfDepsSizeAtLeast = Configure.informOfSingleKeyDurabilityIfDepsSizeAtLeast;
    public static InformOfDurability informOfDurability(TxnId txnId, @Nullable Deps deps)
    {
        if (txnId.is(Any) || deps == null || informOfSingleKeyDurabilityIfDepsSizeAtLeast <= deps.txnIdCount())
            return informOfDurability;

        return InformOfDurability.NONE;
    }

    private static FastExecution fastReadExecution = Configure.fastReadExecution;
    public static boolean fastReadsMayBypassSafeStore(TxnId txnId) { return fastReadExecution == MAY_BYPASS_SAFESTORE && (dataStoreDetectsFutureReads() || txnId.is(EphemeralRead)) && txnId.is(Domain.Key); }
    public static boolean fastReadsMayBypassCommandsForKey(TxnId txnId) { return fastReadExecution != FastExecution.DISABLED && !txnId.is(Txn.Kind.Write) && txnId.is(Domain.Key); }

    private static final boolean fastReadExecutionMayResendTxn = Configure.fastReadExecMayResendTxn;
    public static boolean fastReadExecutionMayResendTxn() { return fastReadExecutionMayResendTxn; }

    private static FastExecution fastWriteExecution = Configure.fastWriteExecution;
    public static boolean fastWritesMayBypassSafeStore() { return fastWriteExecution == MAY_BYPASS_SAFESTORE; }
    public static boolean fastWritesMayBypassCommandsForKey() { return fastWriteExecution != FastExecution.DISABLED; }

    private static boolean dataStoreDetectsFutureReads = Configure.dataStoreDetectsFutureReads;
    public static boolean dataStoreDetectsFutureReads() { return dataStoreDetectsFutureReads; }

    private static CoordinatorBacklogExecution coordinatorBacklogExecution = Configure.coordinatorBacklogExecution;
    public static boolean coordinatorBacklogExecution(Ballot ballot)
    {
        switch (coordinatorBacklogExecution)
        {
            default: throw new UnhandledEnum(coordinatorBacklogExecution);
            case DISABLED: return false;
            case ALWAYS: return true;
            case ON_RECOVERY: return !ballot.equals(Ballot.ZERO);
        }
    }

    private static final boolean permitCoordinatorLocalExecution = Configure.permitCoordinatorLocalExecution;
    public static boolean permitCoordinatorLocalExecution() { return permitCoordinatorLocalExecution; }
    
    private static final boolean permitLocalDelivery = Configure.permitLocalDelivery;
    public static boolean permitLocalDelivery() { return permitLocalDelivery; }

    private static final boolean permitAsyncTasks = Configure.permitAsyncTasks;
    private static final boolean permitAtomicIncrementalTasks = Configure.permitAtomicIncrementalTasks;
    public static boolean permitAtomicIncrementalTasks() { return permitAtomicIncrementalTasks; }
    public static LoadKeys loadKeysAsyncIfPermitted(TxnId txnId)
    {
        if (!permitAsyncTasks)
            return LoadKeys.SYNC;

        if (permitAtomicIncrementalTasks())
            return LoadKeys.ASYNC;
        return managesExecution(txnId) ? LoadKeys.SYNC : LoadKeys.ASYNC;
    }

    private static ReplicaExecution replicaExecution = Configure.replicaExecution;

    /**
     * @return a description of the modifiers that determine how transactions execute (e.g. for logging a test's configuration)
     */
    public static String describeExecution()
    {
        return "replicaExecution=" + replicaExecution + " coordinatorBacklogExecution=" + coordinatorBacklogExecution
               + " fastReadExecution=" + fastReadExecution + " fastWriteExecution=" + fastWriteExecution
               + " dataStoreDetectsFutureReads=" + dataStoreDetectsFutureReads;
    }
    private static final Predicate<? super Txn> permitReplicaExecution = Configure.permitReplicaExecution;

    public static boolean mayExecuteAtReplica(TxnId txnId)
    {
        return replicaExecution != ReplicaExecution.NONE
               && txnId.is(Txn.Kind.Write)
               && txnId.is(SingleKey)
               && txnId.is(Domain.Key);
    }

    public static boolean executeAtReplica(TxnId txnId, @Nullable Txn txn)
    {
        if (!mayExecuteAtReplica(txnId))
            return false;

        switch (replicaExecution)
        {
            default:          throw new UnhandledEnum(replicaExecution);
            case NONE:        return false;
            case BLIND_WRITE: return txn != null && txn.read().keys().isEmpty() && permitReplicaExecution.test(txn);
            case ALL:         return txn != null && permitReplicaExecution.test(txn);
        }
    }

    private static final float replicaExecuteDistributedPersistChance = Configure.replicaExecuteDistributedPersistChance;
    public static boolean replicaExecuteDistributedPersist()
    {
        float chance = replicaExecuteDistributedPersistChance;
        if (chance <= 0f) return false;
        if (chance >= 1f) return true;
        return ThreadLocalRandom.current().nextFloat() < chance;
    }

    public static class QuorumEpochIntersections
    {
        public enum ChaseFixedPoint
        {
            Chase, DoNotChase;
        }

        public enum Include
        {
            // include all nodes and epochs with unsynced ranges
            Unsynced,
            // include only replicas that own the ranges, and only the ownership epochs
            Owned;

            private static Include max(Include a, Include b)
            {
                return a.compareTo(b) >= 0 ? a : b;
            }
        }

        public static class ChaseAndInclude
        {
            public final ChaseFixedPoint chase;
            public final Include include;

            public ChaseAndInclude(ChaseFixedPoint chase, Include include)
            {
                this.chase = chase;
                this.include = include;
            }
        }

        static class Spec
        {
            private static final Pattern PARSE = Pattern.compile("(preaccept|accept|commit|stable|recover)=([+-]{0,2})");

            final ChaseAndInclude preaccept;
            final Include accept, commit, stable, recover;
            final Include preacceptOrRecover, preacceptOrCommit;

            Spec(ChaseAndInclude preaccept, Include accept, Include commit, Include stable, Include recover)
            {
                this.preaccept = preaccept;
                Invariants.require(preaccept.chase == DoNotChase, "PreAccept chasing epoch is not implemented as not needed for current formulation and it complicated some aspects. An implementation can be found in git history.");
                this.accept = accept;
                this.commit = commit;
                this.stable = stable;
                this.recover = recover;
                this.preacceptOrRecover = Include.max(preaccept.include, recover);
                this.preacceptOrCommit = Include.max(preaccept.include, commit);
            }

            static Spec parse(String description)
            {
                Matcher m = PARSE.matcher(description);
                ChaseAndInclude preaccept = null;
                Include accept = null;
                Include commit = null;
                Include stable = null;
                Include recover = null;
                while (m.find())
                {
                    ChaseFixedPoint cfp = DoNotChase;
                    Include include = Owned;
                    String str = m.group(2);
                    for (int i = 0 ; i < str.length() ; ++i)
                    {
                        switch (str.charAt(i))
                        {
                            default: throw new AssertionError("Unexpected char: '" + str.charAt(i) + "'");
                            case '+': cfp = Chase; break;
                            case '-': include = Unsynced; break;
                        }
                    }

                    switch (m.group(1))
                    {
                        default: throw new AssertionError("Unexpected phase: " + m.group(1));
                        case "preaccept": preaccept = new ChaseAndInclude(cfp, include); break;
                        case "accept": accept = include; Invariants.require(cfp == DoNotChase, "Invalid to specify ChaseFixedPoint.Chase for accept"); break;
                        case "commit": commit = include; Invariants.require(cfp == DoNotChase, "Invalid to specify ChaseFixedPoint.Chase for commit"); break;
                        case "stable": stable = include; Invariants.require(cfp == DoNotChase, "Invalid to specify ChaseFixedPoint.Chase for stable"); break;
                        case "recover": recover = include; Invariants.require(cfp == DoNotChase, "Invalid to specify ChaseFixedPoint.Chase for recover"); break;
                    }
                }

                Invariants.require(preaccept != null, "preaccept not specified for quorum epoch intersections: " + description);
                Invariants.require(accept != null, "accept not specified for quorum epoch intersections: " + description);
                Invariants.require(commit != null, "commit not specified for quorum epoch intersections: " + description);
                Invariants.require(stable != null, "stable not specified for quorum epoch intersections: " + description);
                Invariants.require(recover != null, "recover not specified for quorum epoch intersections: " + description);
                return new Spec(preaccept, accept, commit, stable, recover);
            }
        }

        static
        {
            Spec spec = Spec.parse(System.getProperty("accord.quorums.epochs", "preaccept=-,accept=-,commit=-,stable=-,recover=-"));
            preaccept = spec.preaccept;
            accept = spec.accept;
            commit = spec.commit;
            stable = spec.stable;
            recover = spec.recover;
            preacceptOrRecover = spec.preacceptOrRecover;
            preacceptOrCommit = spec.preacceptOrCommit;
        }

        // TODO (desired): support fixed-point chasing for recovery
        public static final ChaseAndInclude preaccept;
        public static final Include accept, commit, stable, recover;
        public static final Include preacceptOrRecover, preacceptOrCommit;
    }

    /**
     * Deliberately (re)introduce known faults, so that we may validate our ability to detect them in testing.
     * These are not final so that tests may switch them between runs in the same JVM (to avoid repeated JIT compilation).
     */
    public static class Faults
    {
        public enum Fault
        {
            /** skip stabilising before execution */
            TXN_INSTABILITY,
            /** discard the PreAccept round's dependencies (expects filterDuplicateDependenciesFromAcceptReply to be off) */
            TXN_DISCARD_PREACCEPT_DEPS,
            SYNC_POINT_INSTABILITY,
            /** discard the PreAccept round's dependencies (expects filterDuplicateDependenciesFromAcceptReply to be off) */
            SYNC_POINT_DISCARD_PREACCEPT_DEPS,
            /**
             * The fast quorum medium path (see {@link #permitFastQuorumMediumPath}) skips Stabilise on Accept(SLOW)
             * when a fast quorum of replicas accept, even though AcceptedSlow only records PreAccept deps (< txnId)
             * and not AcceptOk deps in [txnId, executeAt), allowing a single replica that becomes Stable to report
             * simpleNoWait for an earlier transaction while recovery of the slow-path transaction loses the later dep.
             */
            FAST_QUORUM_MEDIUM_PATH,
            /**
             * The fast quorum medium path (see {@link #permitFastQuorumMediumPath}) uses the privileged coordinator fast
             * quorum sizes, but does not implement the privileged coordinator optimisation for the Accept round, so may
             * execute with an unsafely small quorum.
             */
            PRIVILEGED_FAST_QUORUM_MEDIUM_PATH,
            /**
             * When replying to BeginRecovery(txnId), the privileged coordinator of a later transaction testTxnId does
             * not record its own coordinator deps, so fails to report testTxnId in supersedingCoordRejects (the WP set)
             * when it did not vote for txnId's fast path.
             */
            PRIVILEGED_COORD_RECOVERY_WP,
            /**
             * In Recover, await Committed deps (HasCommittedDeps) rather than Stable deps (HasStableDeps) for simpleWait
             * transactions (cf. ffb198436).
             */
            RECOVER_AWAIT_COMMITTED_DEPS,
            /**
             * In BeginRecovery.Visitor, add an earlier transaction with IS_PROPOSED_OR_STABLE_DEP to simpleNoWait even
             * when its status is COMMITTED or ACCEPTED (rather than only when STABLE or APPLIED; cf. b86550c154).
             */
            BEGIN_RECOVERY_COMMITTED_NO_WAIT,
            /**
             * In Propose.mergeNewDeps, do not mark dependencies < txnId that were not in PreAccept deps as UNSTABLE
             * when TrackStable is enabled (cf. d5ac6b6ab / 8229cbf26).
             */
            PROPOSE_NO_MARK_UNSTABLE,
            /**
             * In LatestDeps.Merge.forProposal, ignore coordinatedDeps for DepsFromCoordinator and use only replicas'
             * locally computed deps (cf. d3c593558).
             */
            PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS,
            /**
             * In Commands.commit / validate, do not reject StableFastPath when a recovery ballot has been promised,
             * and do not intersect UNSTABLE flags from an accepted recovery proposal (cf. 62b6d6883).
             */
            STABLE_FAST_PATH_IGNORE_PROMISED,
            /**
             * In ExecuteTxn.onDone, send Stable messages on failure even when isPrivilegedVoteCommitting (i.e. when
             * the privileged coordinator's own local fast-path commit failed; cf. 8229cbf26).
             */
            PRIVILEGED_COMMIT_FAILURE_SENDS_STABLE,
            /**
             * In BeginRecovery, do not wait for earlier PreAccepted/NotAccepted transactions when either transaction
             * uses a privileged coordinator fast path (cf. cd7f49564 / f543f7dae).
             */
            PRIVILEGED_SKIP_EARLIER_WAIT,
            /**
             * In Recover, when inferFastPathDecision returns Accept, propose immediately without awaiting simpleWait
             * (cf. 344c20b6d).
             */
            RECOVER_ACCEPT_SKIP_WAIT,
            /**
             * In Commands.maybeRejectAccept, allow NotAccept (AcceptedInvalidate) when already PreCommitted (cf. 154c05f50).
             */
            NOT_ACCEPT_PRECOMMITTED,
            /**
             * Permit privileged coordinator fast paths across multiple keys or shards without multi-shard coordinator
             * optimisation (cf. fc4a76988, and Node.nextTxnId's multi key check).
             */
            PRIVILEGED_MULTI_SHARD,
            /**
             * Replica execution of all single-key writes without dataStoreDetectsFutureReads or blind-write ReadData
             * handling (cf. fc4a76988).
             */
            REPLICA_EXECUTION,

            // The following reintroduce bugs fixed alongside the directed burn test (see the field of the same name, in
            // camel case, for each). Some concern topology changes, multiple epochs, pruning or journal compaction, which
            // the directed burn test does not (yet) exercise.
            REACCEPT_KEEPS_MAX_CONFLICTS,
            RECOVER_REJECTS_FOR_NON_ELECTOR,
            RECOVER_COORD_VOTE_WAIT_USES_RF,
            LATEST_DEPS_TIE_KEEPS_LEFT,
            INVALIDATE_REQUIRES_PROMISES,
            MAX_CONFLICT_EPOCH_MAJOR_MERGE,
            MAX_CONFLICT_IGNORES_NEWER_EPOCH,
            PERSIST_INSUFFICIENT_EPOCHS_IS_FINAL,
            RETIRED_DRAIN_IGNORES_EMPTY,
            READY_TO_EXECUTE_SKIPS_NEWEST,
            VISIT_SKIPS_TRAILING_LOADING_PRUNED,
            PARTIAL_CLEANUP_TRUNCATES,
            PROPAGATE_THROWS_ON_RETRYABLE_COMMIT,
            LATEST_DEPS_DROPS_COORDINATOR_DEPS,
            RECOVER_SKIPS_UNSTABLE_EARLIER_DEP,
            REJECTED_IGNORED_WITHOUT_MEDIUM_PATH,
            RECOVER_AWAIT_ACCEPTS_UNSTABLE_DEP,
            PROPAGATE_DEFINES_AT_ZERO_BALLOT,

            // held-out set 2 (FaultBench group HELDOUT2); deliberately undocumented here
            H2_01, H2_02, H2_03, H2_04, H2_05, H2_06, H2_07, H2_08, H2_09, H2_10, H2_11, H2_12,
            H2_13, H2_14, H2_15, H2_16, H2_17, H2_18, H2_19, H2_20, H2_21, H2_22, H2_23, H2_24
        }

        /** for testing: the number of times each fault has (or may have) altered behaviour */
        public static final long[] activations = new long[Fault.values().length];

        /** for testing: notified of every activation (e.g. to record when in a run a fault was first activated) */
        public static java.util.function.Consumer<Fault> onActivated;

        public static void activated(Fault fault)
        {
            ++activations[fault.ordinal()];
            java.util.function.Consumer<Fault> listener = onActivated;
            if (listener != null)
                listener.accept(fault);
        }

        /**
         * @return {@code enabled}, counting an activation of {@code fault} if true
         */
        public static boolean activatedIf(boolean enabled, Fault fault)
        {
            if (enabled)
                activated(fault);
            return enabled;
        }

        /**
         * Merge max conflicts with {@link Timestamp#mergeMax}, or (with {@link #maxConflictEpochMajorMerge}) with the
         * epoch-major {@link Timestamp#max}, which may drop the highest hlc
         */
        public static Timestamp mergeMaxConflict(Timestamp a, Timestamp b)
        {
            Timestamp merged = Timestamp.mergeMax(a, b);
            if (!maxConflictEpochMajorMerge)
                return merged;
            Timestamp faulty = Timestamp.max(a, b);
            if (!faulty.equals(merged))
                activated(Fault.MAX_CONFLICT_EPOCH_MAJOR_MERGE);
            return faulty;
        }

        /** for testing: notified of the dependencies discarded by the discard pre-accept deps faults */
        public static BiConsumer<TxnId, Deps> onDiscardedDeps;

        /**
         * for testing: notified when a max conflict query begins (returning a token, e.g. a snapshot of replicas'
         * state) and when it decides its result, with the newest epoch any reply reported
         */
        public interface MaxConflictListener
        {
            Object onStart(accord.local.Node node, accord.primitives.Routables<?> scope, long epoch);
            /** a reply counted towards the query's result (before it decides) */
            default void onReply(Object token, accord.local.Node.Id from, Timestamp maxConflict) {}
            void onResult(Object token, Timestamp result, long latestEpochReported);
        }
        public static MaxConflictListener onMaxConflict;

        public static boolean txnInstability, txnDiscardPreAcceptDeps;
        public static boolean syncPointInstability, syncPointDiscardPreAcceptDeps;
        public static boolean fastQuorumMediumPath = true;
        public static boolean privilegedFastQuorumMediumPath;
        public static boolean privilegedCoordRecoveryWp;
        public static boolean recoverAwaitCommittedDeps;
        public static boolean beginRecoveryCommittedNoWait;
        public static boolean proposeNoMarkUnstable;
        public static boolean privilegedRecoveryIgnoreCoordDeps;
        public static boolean stableFastPathIgnorePromised;
        public static boolean privilegedCommitFailureSendsStable;
        public static boolean privilegedSkipEarlierWait;
        public static boolean recoverAcceptSkipWait;
        public static boolean notAcceptPrecommitted;
        public static boolean privilegedMultiShard;
        public static boolean replicaExecution;

        // the following reintroduce bugs fixed alongside the directed burn test
        // a re-Accept at a later executeAt without a status change does not raise maxConflicts
        public static boolean reacceptKeepsMaxConflicts;
        // recovery infers a fast path reject from a later privileged coordinator that is not a fast path elector in our epoch
        public static boolean recoverRejectsForNonElector;
        // recovery only waits on a later privileged coordinator's vote if the fast quorum includes every replica, not every elector
        public static boolean recoverCoordVoteWaitUsesRf;
        // LatestDeps keeps the left entry on a PreAccept-phase tie, so may drop DepsFromCoordinator depending on reply order
        public static boolean latestDepsTieKeepsLeft;
        // Invalidate requires a promise from every shard even when a shard is final only by virtue of a truncated decision
        public static boolean invalidateRequiresPromises;
        // max conflicts are merged using epoch-major Timestamp.max, so the highest hlc may be dropped
        public static boolean maxConflictEpochMajorMerge;
        // CoordinateMaxConflict does not query the quorums of a newer epoch reported by a replica
        public static boolean maxConflictIgnoresNewerEpoch;
        // Persist treats an InsufficientEpochs Apply reply as final and resends untracked, so stops accounting for the replica
        public static boolean persistInsufficientEpochsIsFinal;
        // TopologyManager drains retired pending epochs without checking PendingEpochs is non-empty
        public static boolean retiredDrainIgnoresEmpty;
        // CommandsForKey.hasUniqueHlcAndIsReadyToExecute never examines the newest byId entry
        public static boolean readyToExecuteSkipsNewest;
        // CommandsForKey.visit(startedBefore) omits visible loadingPruned entries not followed by a byId entry
        public static boolean visitSkipsTrailingLoadingPruned;
        // partial journal compaction may TRUNCATE (dropping the outcome) a record that full compaction would retain
        public static boolean partialCleanupTruncates;
        // Propagate throws on InsufficientEpochs or Rejected commit outcomes, rather than retrying
        public static boolean propagateThrowsOnRetryableCommit;
        // LatestDeps keeps only the coordinatedDeps of the entry that wins a reduction, dropping those of a DepsFromCoordinator entry
        public static boolean latestDepsDropsCoordinatorDeps;
        // BeginRecovery does not wait on an earlier, proposed but not stable, dependency that may execute after us
        public static boolean recoverSkipsUnstableEarlierDep;
        // a NoMediumPath coordinator ignores a REJECTED vote when the tracker counts medium path votes, and so may
        // commit a REJECTED-flagged executeAt on the slow path
        public static boolean rejectedIgnoredWithoutMediumPath;
        // RecoverAwait treats an UNSTABLE dependency (first found by the Accept round) as witnessing the recovering transaction
        public static boolean recoverAwaitAcceptsUnstableDep;
        // Propagate of a recovered (promised > ZERO) PreCommitted/Committed transaction defines it with a Ballot.ZERO
        // preaccept, which the raised promise rejects, so the home store does not install the definition
        public static boolean propagateDefinesAtZeroBallot;

        // held-out set 2 (FaultBench group HELDOUT2); deliberately undocumented here
        public static boolean h2_01, h2_02, h2_03, h2_04, h2_05, h2_06, h2_07, h2_08, h2_09, h2_10, h2_11, h2_12,
                              h2_13, h2_14, h2_15, h2_16, h2_17, h2_18, h2_19, h2_20, h2_21, h2_22, h2_23, h2_24;

        /*
         * Enable the faults named (comma separated, by field name, e.g. -Daccord.faults=latestDepsTieKeepsLeft) in
         * {@code accord.faults}. Declared after the fields, so that their initialisers do not overwrite these settings.
         * Note that {@link #unsafeSet} overrides these.
         */
        static
        {
            for (String name : System.getProperty("accord.faults", "").split(","))
            {
                name = name.trim();
                if (name.isEmpty())
                    continue;

                try { Faults.class.getField(name).setBoolean(null, true); }
                catch (NoSuchFieldException | IllegalAccessException | IllegalArgumentException e) { throw new IllegalArgumentException("Unknown fault: " + name, e); }
            }
        }

        public static boolean discardPreAcceptDeps(TxnId txnId)
        {
            return (txnDiscardPreAcceptDeps | syncPointDiscardPreAcceptDeps)
                   && (txnId.isSyncPoint() ? syncPointDiscardPreAcceptDeps : txnDiscardPreAcceptDeps);
        }

        /**
         * Testing only: enable exactly the specified faults
         */
        public static void unsafeSet(Set<Fault> faults)
        {
            txnInstability = faults.contains(Fault.TXN_INSTABILITY);
            txnDiscardPreAcceptDeps = faults.contains(Fault.TXN_DISCARD_PREACCEPT_DEPS);
            syncPointInstability = faults.contains(Fault.SYNC_POINT_INSTABILITY);
            syncPointDiscardPreAcceptDeps = faults.contains(Fault.SYNC_POINT_DISCARD_PREACCEPT_DEPS);
            fastQuorumMediumPath = faults.contains(Fault.FAST_QUORUM_MEDIUM_PATH) || faults.contains(Fault.PRIVILEGED_FAST_QUORUM_MEDIUM_PATH);
            privilegedFastQuorumMediumPath = faults.contains(Fault.PRIVILEGED_FAST_QUORUM_MEDIUM_PATH);
            privilegedCoordRecoveryWp = faults.contains(Fault.PRIVILEGED_COORD_RECOVERY_WP);
            recoverAwaitCommittedDeps = faults.contains(Fault.RECOVER_AWAIT_COMMITTED_DEPS);
            beginRecoveryCommittedNoWait = faults.contains(Fault.BEGIN_RECOVERY_COMMITTED_NO_WAIT);
            proposeNoMarkUnstable = faults.contains(Fault.PROPOSE_NO_MARK_UNSTABLE);
            privilegedRecoveryIgnoreCoordDeps = faults.contains(Fault.PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS);
            stableFastPathIgnorePromised = faults.contains(Fault.STABLE_FAST_PATH_IGNORE_PROMISED);
            privilegedCommitFailureSendsStable = faults.contains(Fault.PRIVILEGED_COMMIT_FAILURE_SENDS_STABLE);
            privilegedSkipEarlierWait = faults.contains(Fault.PRIVILEGED_SKIP_EARLIER_WAIT);
            recoverAcceptSkipWait = faults.contains(Fault.RECOVER_ACCEPT_SKIP_WAIT);
            notAcceptPrecommitted = faults.contains(Fault.NOT_ACCEPT_PRECOMMITTED);
            privilegedMultiShard = faults.contains(Fault.PRIVILEGED_MULTI_SHARD);
            replicaExecution = faults.contains(Fault.REPLICA_EXECUTION);
            reacceptKeepsMaxConflicts = faults.contains(Fault.REACCEPT_KEEPS_MAX_CONFLICTS);
            recoverRejectsForNonElector = faults.contains(Fault.RECOVER_REJECTS_FOR_NON_ELECTOR);
            recoverCoordVoteWaitUsesRf = faults.contains(Fault.RECOVER_COORD_VOTE_WAIT_USES_RF);
            latestDepsTieKeepsLeft = faults.contains(Fault.LATEST_DEPS_TIE_KEEPS_LEFT);
            invalidateRequiresPromises = faults.contains(Fault.INVALIDATE_REQUIRES_PROMISES);
            maxConflictEpochMajorMerge = faults.contains(Fault.MAX_CONFLICT_EPOCH_MAJOR_MERGE);
            maxConflictIgnoresNewerEpoch = faults.contains(Fault.MAX_CONFLICT_IGNORES_NEWER_EPOCH);
            persistInsufficientEpochsIsFinal = faults.contains(Fault.PERSIST_INSUFFICIENT_EPOCHS_IS_FINAL);
            retiredDrainIgnoresEmpty = faults.contains(Fault.RETIRED_DRAIN_IGNORES_EMPTY);
            readyToExecuteSkipsNewest = faults.contains(Fault.READY_TO_EXECUTE_SKIPS_NEWEST);
            visitSkipsTrailingLoadingPruned = faults.contains(Fault.VISIT_SKIPS_TRAILING_LOADING_PRUNED);
            partialCleanupTruncates = faults.contains(Fault.PARTIAL_CLEANUP_TRUNCATES);
            propagateThrowsOnRetryableCommit = faults.contains(Fault.PROPAGATE_THROWS_ON_RETRYABLE_COMMIT);
            latestDepsDropsCoordinatorDeps = faults.contains(Fault.LATEST_DEPS_DROPS_COORDINATOR_DEPS);
            recoverSkipsUnstableEarlierDep = faults.contains(Fault.RECOVER_SKIPS_UNSTABLE_EARLIER_DEP);
            rejectedIgnoredWithoutMediumPath = faults.contains(Fault.REJECTED_IGNORED_WITHOUT_MEDIUM_PATH);
            recoverAwaitAcceptsUnstableDep = faults.contains(Fault.RECOVER_AWAIT_ACCEPTS_UNSTABLE_DEP);
            propagateDefinesAtZeroBallot = faults.contains(Fault.PROPAGATE_DEFINES_AT_ZERO_BALLOT);
            h2_01 = faults.contains(Fault.H2_01);
            h2_02 = faults.contains(Fault.H2_02);
            h2_03 = faults.contains(Fault.H2_03);
            h2_04 = faults.contains(Fault.H2_04);
            h2_05 = faults.contains(Fault.H2_05);
            h2_06 = faults.contains(Fault.H2_06);
            h2_07 = faults.contains(Fault.H2_07);
            h2_08 = faults.contains(Fault.H2_08);
            h2_09 = faults.contains(Fault.H2_09);
            h2_10 = faults.contains(Fault.H2_10);
            h2_11 = faults.contains(Fault.H2_11);
            h2_12 = faults.contains(Fault.H2_12);
            h2_13 = faults.contains(Fault.H2_13);
            h2_14 = faults.contains(Fault.H2_14);
            h2_15 = faults.contains(Fault.H2_15);
            h2_16 = faults.contains(Fault.H2_16);
            h2_17 = faults.contains(Fault.H2_17);
            h2_18 = faults.contains(Fault.H2_18);
            h2_19 = faults.contains(Fault.H2_19);
            h2_20 = faults.contains(Fault.H2_20);
            h2_21 = faults.contains(Fault.H2_21);
            h2_22 = faults.contains(Fault.H2_22);
            h2_23 = faults.contains(Fault.H2_23);
            h2_24 = faults.contains(Fault.H2_24);
        }
    }}
