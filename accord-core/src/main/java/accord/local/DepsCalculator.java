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

package accord.local;

import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.coordinate.ExecuteFlag.ExecuteFlags;
import accord.local.CommandSummaries.SummaryStatus;
import accord.local.MaxDecidedRX.DecidedRX;
import accord.messages.Reply;
import accord.messages.ReplyList;
import accord.primitives.Deps;
import accord.primitives.EpochSupplier;
import accord.primitives.Participants;
import accord.primitives.Range;
import accord.primitives.RangeDeps;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Status.Durability;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.primitives.Unseekable;
import accord.primitives.Unseekables;
import accord.utils.Invariants;
import accord.utils.UnhandledEnum;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;
import accord.utils.async.AsyncResults.AbstractImmediate;
import accord.utils.async.CancellableAsyncResult;

import static accord.coordinate.ExecuteFlag.HAS_UNIQUE_HLC;
import static accord.coordinate.ExecuteFlag.READY_TO_EXECUTE;
import static accord.local.CommandSummaries.SummaryStatus.APPLIED;
import static accord.local.DepsCalculator.Initialised.DONE;
import static accord.local.DepsCalculator.Initialised.INCOMPLETE;
import static accord.local.DepsCalculator.Initialised.REJECTED;
import static accord.local.LoadKeys.INCR;
import static accord.primitives.Txn.Kind.EphemeralRead;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static accord.utils.Invariants.illegalState;

public abstract class DepsCalculator extends Deps.Builder implements CommandSummaries.ActiveCommandVisitor<TxnId, DepsCalculator.MinDependencyCalculator>, Consumer<SafeCommandStore>, ExecutionContext
{
    public static class MinDependencyCalculator
    {
        final MaxDecidedRX maxDecidedRX;
        final DecidedRX minDecidedRx;
        final TxnId txnId;
        Unseekable prevKeyOrRange;
        // null if a later sync point is decided, so that we may not filter by it
        DecidedRX prevDecidedRx;
        // prevKeyOrRange's value regardless of later sync points, for appliedAtQuorum; for a range computed only if needed
        DecidedRX prevAppliedRx;

        MinDependencyCalculator(MaxDecidedRX maxDecidedRX, Unseekables<?> keysOrRanges, TxnId txnId)
        {
            this.maxDecidedRX = maxDecidedRX;
            this.minDecidedRx = maxDecidedRX.forDeps(keysOrRanges, txnId);
            this.txnId = txnId;
        }

        /**
         * A dependency decided by an earlier sync point may be omitted only if this cannot mislead its recovery, which
         * may treat a later sync point that did not witness it as evidence it did not take the fast path. That holds
         * for sync points and durably committed transactions, and for any transaction a quorum has applied, as
         * recovery will find its outcome.
         */
        boolean include(Durability durability, Unseekable keyOrRange, TxnId depId)
        {
            if (!isDecided(keyOrRange, depId))
                return true;

            if (durability.isDurablyCommitted() || depId.isSyncPoint())
                return false;

            // TODO (expected): recovery could instead consider only the first sync point above it, so that we may omit
            //  any decided dependency; but a recovery coordinator may not know of an intervening sync point, so we
            //  would need to track the lowest superseding sync point
            return !isQuorumApplied(keyOrRange, depId);
        }

        private boolean isDecided(Unseekable keyOrRange, TxnId depId)
        {
            if (minDecidedRx != null && minDecidedRx.excludeDecided(depId))
                return true;

            select(keyOrRange);
            return prevDecidedRx != null && prevDecidedRx.excludeDecided(depId);
        }

        private boolean isQuorumApplied(Unseekable keyOrRange, TxnId depId)
        {
            if (minDecidedRx != null && minDecidedRx.isQuorumApplied(depId))
                return true;

            select(keyOrRange);
            if (prevAppliedRx == null)
                prevAppliedRx = maxDecidedRX.min(Ranges.of((Range) keyOrRange));
            return prevAppliedRx.isQuorumApplied(depId);
        }

        private void select(Unseekable keyOrRange)
        {
            if (keyOrRange.equals(prevKeyOrRange))
                return;

            prevKeyOrRange = keyOrRange;
            if (keyOrRange.domain() == Domain.Key)
            {
                prevAppliedRx = maxDecidedRX.get((RoutingKey) keyOrRange);
                prevDecidedRx = prevAppliedRx.forDeps(txnId);
            }
            else
            {
                prevDecidedRx = maxDecidedRX.forDeps(keyOrRange, txnId);
                // if non-null this is the minimum over the range
                prevAppliedRx = prevDecidedRx;
            }
        }
    }

    public static final class SynchronousDepsCalculator extends DepsCalculator
    {
        public SynchronousDepsCalculator(TxnId txnId, Timestamp executeAt, Participants<?> touches)
        {
            super(txnId, executeAt, touches);
        }

        public Deps calculate(SafeCommandStore safeStore, long minEpoch, boolean rejectIfRedundant)
        {
            Initialised initialised = initialise(safeStore, minEpoch, rejectIfRedundant);
            switch (initialised)
            {
                default: throw new UnhandledEnum(initialised);
                case INCOMPLETE: throw illegalState("Could not calculate dependencies - must have declared insufficient ExecutionContext (%s vs %s)", safeStore.context(), this);
                case REJECTED: return null;
                case DONE: return deps();
            }
        }

        public static Deps calculateDeps(SafeCommandStore safeStore, TxnId txnId, StoreParticipants participants, long minEpoch, Timestamp executeAt, boolean rejectIfRedundant)
        {
            return calculateDeps(safeStore, txnId, participants.touches(), minEpoch, executeAt, rejectIfRedundant);
        }

        public static Deps calculateDeps(SafeCommandStore safeStore, TxnId txnId, Participants<?> touches, long minEpoch, Timestamp executeAt, boolean rejectIfRedundant)
        {
            try (SynchronousDepsCalculator calculator = new SynchronousDepsCalculator(txnId, executeAt, touches))
            {
                return calculator.calculate(safeStore, minEpoch, rejectIfRedundant);
            }
        }
    }

    public abstract static class AbstractDepsReply<R extends AbstractDepsReply<R>> extends AbstractImmediate<R> implements ReplyList<R>, Reply, CancellableAsyncResult<R>
    {
        @Override
        public boolean isSuccess()
        {
            return true;
        }

        @Override
        public AsyncResult<R> invoke(BiConsumer<? super R, Throwable> callback)
        {
            callback.accept((R)this, null);
            return this;
        }

        @Override
        public int size()
        {
            return 1;
        }

        @Override
        public CancellableAsyncResult<R> get(int i)
        {
            Invariants.requireArgument(i == 0);
            return this;
        }

        @Override
        public void cancel()
        {
        }

        @Override
        public void cancelReplies()
        {
        }
    }

    static class AsyncDepsReply<R extends AbstractDepsReply<R>> extends AsyncResults.CancellableChain<R> implements ReplyList<R>
    {
        public AsyncDepsReply(AsyncChain<R> chain)
        {
            super(chain);
        }

        @Override
        public int size()
        {
            return 1;
        }

        @Override
        public CancellableAsyncResult<R> get(int i)
        {
            Invariants.require(i == 0);
            return this;
        }

        @Override
        public void cancelReplies()
        {
            cancel();
        }
    }

    public abstract static class DepsReplyCalculator<R extends AbstractDepsReply<R>> extends DepsCalculator implements Function<Void, R>
    {
        public DepsReplyCalculator(TxnId txnId, Timestamp executeAt, StoreParticipants participants)
        {
            super(txnId, executeAt, participants);
        }

        public DepsReplyCalculator(TxnId txnId, Timestamp executeAt, Participants<?> touches)
        {
            super(txnId, executeAt, touches);
        }

        public ReplyList<R> calculate(SafeCommandStore safeStore, long minEpoch, boolean nullIfRedundant)
        {
            Initialised initialised;
            try
            {
                initialised = initialise(safeStore, minEpoch, nullIfRedundant);
            }
            catch (Throwable t)
            {
                close();
                throw t;
            }

            switch (initialised)
            {
                default: throw new UnhandledEnum(initialised);
                case REJECTED:
                    return null;
                case DONE:
                    return apply(null);
                case INCOMPLETE:
                    AsyncChain<R> chain = safeStore.commandStore().continuationChain(this, this).map(this);
                    return new AsyncDepsReply<>(chain);
            }
        }
    }

    // TODO (expected): we can also track whether we have only single-key writes that have been Accepted with ballot 0 (or timestamp != t0), or else Committed[1];
    //  in this case we can decide immediately if we have a unique hlc as we don't run the risk of other keys inserting some arbitrary timestamp
    //  [1] probably unsafe to use Accepted with ballot > 0, as there could be a timestamp battle, and the timestamp we see might not be the one that gets decided.
    protected final TxnId txnId;
    protected final Timestamp executeAt;
    private final Participants<?> touches;
    private RangeDeps redundant;
    private long sumUnappliedAge, maxUnappliedAge;
    private int unappliedCount;
    private long maxAppliedHlc;
    private MinDependencyCalculator minDepCalc;

    public DepsCalculator(TxnId txnId, Timestamp executeAt, StoreParticipants touches)
    {
        this(txnId, executeAt, touches.touches());
    }

    public DepsCalculator(TxnId txnId, Timestamp executeAt, Participants<?> touches)
    {
        super(true);
        this.txnId = txnId;
        this.touches = touches;
        this.executeAt = executeAt.equals(txnId) ? txnId : executeAt;
    }

    @Override
    public final void visit(TxnId self, @Nullable MinDependencyCalculator minDepCalc, SummaryStatus status, Durability durability, Unseekable keyOrRange, TxnId depId)
    {
        if (minDepCalc != null && !minDepCalc.include(durability, keyOrRange, depId))
            return;

        if (self == null || !self.equals(depId))
            add(keyOrRange, depId);

        if (status.compareTo(APPLIED) < 0)
        {
            unappliedCount += 1;
            long age = Math.max(0, executeAt.hlc() - depId.hlc());
            sumUnappliedAge += age;
            if (age > maxUnappliedAge)
                maxUnappliedAge = age;
        }
    }

    @Override
    public final void visitMaxAppliedHlc(long maxAppliedHlc)
    {
        if (maxAppliedHlc > this.maxAppliedHlc)
            this.maxAppliedHlc = maxAppliedHlc;
    }

    public final ExecuteFlags executeFlags()
    {
        ExecuteFlags flags = ExecuteFlags.none();
        if (unappliedCount == 0)
        {
            flags = flags.with(READY_TO_EXECUTE);
            // we don't know whether hlc is unique unless dependencies have applied
            if (maxAppliedHlc < txnId.hlc())
                flags = flags.with(HAS_UNIQUE_HLC);
        }
        return flags;
    }

    public final Deps deps()
    {
        Deps result = super.build();
        result = new Deps(result.keyDeps, result.rangeDeps.with(redundant));
        Invariants.require(!txnId.isVisible() || !result.contains(txnId));
        return result;
    }

    public final Timestamp executeAt(Timestamp witnessedAt, Node node)
    {
        Timestamp executeAt = witnessedAt;
        if (unappliedCount > 0 && node.agent().softReject(unappliedCount, maxUnappliedAge, sumUnappliedAge))
            executeAt = executeAt.addFlag(Timestamp.Flag.SOFT_REJECT);
        return executeAt;
    }

    public enum Initialised
    {
        REJECTED, DONE, INCOMPLETE
    }

    public final Initialised initialise(SafeCommandStore safeStore, long minEpoch, boolean rejectIfRedundant)
    {
        try (RangeDeps.BuilderByRange redundantBuilder = RangeDeps.builderByRange())
        {
            redundant = safeStore.redundantBefore().collectDeps(touches, redundantBuilder, EpochSupplier.constant(minEpoch), executeAt)
                                 .build();
        }

        if (rejectIfRedundant && !txnId.is(EphemeralRead))
        {
            TxnId maxRedundantBefore = redundant.maxTxnId(null);
            if (maxRedundantBefore != null && maxRedundantBefore.compareTo(executeAt) >= 0)
            {
                Invariants.require(maxRedundantBefore.isSyncPoint());
                return REJECTED;
            }
        }

        // the main difference between RX and RV is whether we apply this filtering
        if (txnId.is(ExclusiveSyncPoint))
            minDepCalc = new MinDependencyCalculator(safeStore.maxDecidedRX(), touches, txnId);

        safeStore.visit(touches, executeAt, txnId.witnesses(), this, executeAt == txnId ? null : txnId, minDepCalc);
        if (safeStore.context().keys().containsAll(touches))
            return DONE;

        return INCOMPLETE;
    }

    @Override
    public void accept(SafeCommandStore safeStore)
    {
        try
        {
            safeStore.visit(null, executeAt, txnId.witnesses(), this, executeAt == txnId ? null : txnId, minDepCalc);
        }
        catch (Throwable t)
        {
            try { close(); }
            catch (Throwable t2) { try { t.addSuppressed(t2); } catch (Throwable ignore) {} }
            throw t;
        }
    }

    @Override
    public TxnId primaryTxnId()
    {
        return txnId;
    }

    @Override
    public String reason()
    {
        return "Calculate Deps";
    }

    @Override
    public boolean abandonPartialSuccess()
    {
        return true;
    }

    @Override
    public Unseekables<?> keys()
    {
        return touches;
    }

    @Override
    public LoadKeys loadKeys()
    {
        return INCR;
    }

    @Override
    public FindKeys findKeys()
    {
        return FindKeys.CONFLICTS;
    }

    @Override
    public ExecutionSequence executionSequence()
    {
        return ExecutionSequence.ATOMIC;
    }
}
