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

package accord.primitives;

import java.util.AbstractList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.local.cfk.CommandsForKey;
import accord.utils.IndexedFunction;
import accord.utils.Invariants;
import accord.utils.MergeFewDisjointSortedListsCursor;
import accord.utils.RelationMultiMap;
import accord.utils.SortedArrays;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.SortedList;
import accord.utils.SortedList.MergeCursor;
import accord.utils.TriFunction;
import accord.utils.UnhandledEnum;

import static accord.local.cfk.CommandsForKey.managesExecution;
import static accord.primitives.Routables.Slice.Minimal;
import static accord.primitives.Timestamp.Flag.UNSTABLE;

/**
 * A collection of transaction dependencies, keyed by the key or range on which they were adopted.
 *
 * Dependencies are used in the following phases:
 *
 *  - PreAccept calculates dependencies that contain TxnId < the proposed TxnId
 *      - if the fast path is taken, these dependencies are used immediately for execution
 *      - if the slow path is taken, these dependencies are proposed in the Accept phase
 *  - Accept phase calculates dependencies that contain TxnId < the proposed executeAt; these are merged with those found during the PreAccept phase
 *  - Commit phase simply makes these dependencies durable
 *
 *  Dependencies are mostly calculated by CommandsForKey, which has some efficiency tricks, including pruning both itself
 *  and transitive dependencies in any calculation. This means that
 *   - Dependencies will omit any transaction that is known to be a durable dependency of another transaction that has been included.
 *     This mechanism is performed in isolation by each replica, so a final set of Deps may contain redundant transactions.
 *   - CommandsForKey may prune already-applied transactions. This means we can in some circumstances try to calculate
 *     dependencies for a timestamp that occurs before the prune point. If this happens, we insert a future dependency,
 *     so it is possible for Deps to contain TxnId > their intended bound.
 *      - This can occur for regular transactions with old TxnId during PreAccept; in this case we always propose an executeAt that is greater than this inserted Dep
 *      - This can occur for SyncPoint and ExclusiveSyncPoint because they are invisible to other transactions and only
 *        create happens-before edges. So they may have their dependencies calculated at any point after pruning may happen.
 *        In this case, CommandsForKey uses this future dependency to ensure its earlier dependencies are up-to-date before
 *        deciding the execution sequence for the SyncPoint/ExclusiveSyncPoint.
 */
public class Deps
{
    public static final Deps NONE = new Deps(KeyDeps.NONE, RangeDeps.NONE);

    public interface DepList extends SortedList<TxnId> { }

    public static class DepArrayList extends SortedArrayList<TxnId> implements DepList
    {
        public DepArrayList(SortedArrayList<TxnId> copy) { super(copy.backingArrayUnsafe()); }
        public DepArrayList(TxnId[] array) { super(array); }
    }

    public static class DepRelationList extends RelationMultiMap.SortedRelationList<TxnId> implements DepList
    {
        public static final DepRelationList EMPTY = new DepRelationList(TxnId.NO_TXNIDS, RelationMultiMap.NO_INTS, 0, 0);
        public DepRelationList(TxnId[] values, int[] ids, int startIndex, int endIndex) { super(values, ids, startIndex, endIndex); }
    }

    /**
     * A dependency may carry only {@link Timestamp#DEPS_FLAGS}, so that merging copies by the union of their
     * flags is meaningful.
     */
    static void requireDepFlags(TxnId txnId)
    {
        Invariants.require((txnId.flags() & Timestamp.NON_IDENTITY_FLAGS & ~Timestamp.DEPS_FLAGS) == 0, "%s carries flags a dependency may not", txnId);
    }

    public static Builder builder(boolean buildRangeByTxnId)
    {
        return new Builder(buildRangeByTxnId);
    }

    // TODO (desired): cache this object per thread
    public static abstract class AbstractBuilder<T extends Deps> implements AutoCloseable
    {
        final KeyDeps.Builder keyBuilder;
        final RangeDeps.AbstractRangeBuilder<?, ?> rangeBuilder;

        AbstractBuilder(boolean buildRangesByTxnId)
        {
            this.keyBuilder = KeyDeps.builder();
            this.rangeBuilder = buildRangesByTxnId ? RangeDeps.byTxnIdBuilder() : RangeDeps.builderByRange();
        }

        public AbstractBuilder<T> add(Unseekable keyOrRange, TxnId txnId)
        {
            Invariants.requireArgument(keyOrRange.domain() == txnId.domain(), "%s is not same domain as %s", keyOrRange,  txnId);
            requireDepFlags(txnId);
            switch (txnId.domain())
            {
                default: throw new AssertionError();
                case Key:
                    Invariants.require(managesExecution(txnId));
                    keyBuilder.add(keyOrRange.asRoutingKey(), txnId);
                    break;

                case Range:
                    rangeBuilder.add(keyOrRange.asRange(), txnId);
                    break;
            }
            return this;
        }

        public abstract T build();

        @Override
        public void close()
        {
            keyBuilder.close();
            if (rangeBuilder != null)
                rangeBuilder.close();
        }
    }

    public static class Builder extends AbstractBuilder<Deps>
    {
        public Builder(boolean buildRangesByTxnId)
        {
            super(buildRangesByTxnId);
        }

        @Override
        public Deps build()
        {
            return new Deps(keyBuilder.build(), rangeBuilder.build());
        }
    }

    /**
     * key dependencies where the execution will be managed by {@link CommandsForKey}, so {@link accord.local.Command.WaitingOn} will wait only on the Key.
     * This is essentially plain reads and writes.
     *
     * i.e. where {@code CommandsForKey.managesExecution}
     */
    public final KeyDeps keyDeps;

    /**
     * Range transaction dependencies. The execution of these is equivalent to {@code directKeyDeps}, in that they are
     * managed via direct relationships in {@link accord.local.Command.WaitingOn}.
     */
    public final RangeDeps rangeDeps;

    public Deps(Deps copy)
    {
        this.keyDeps = copy.keyDeps;
        this.rangeDeps = copy.rangeDeps;
    }

    public Deps(KeyDeps keyDeps, RangeDeps rangeDeps)
    {
        this.keyDeps = keyDeps;
        this.rangeDeps = rangeDeps;
    }

    public boolean contains(TxnId txnId)
    {
        return applyToId(txnId, KeyOrRangeDeps::contains);
    }

    public boolean intersects(TxnId txnId, Ranges ranges)
    {
        return applyToId(txnId, ranges, KeyOrRangeDeps::intersects);
    }

    public MergeCursor<TxnId, DepList> txnIds(RoutingKey key)
    {
        DepList keyDeps = this.keyDeps.txnIdsWithFlags(key);
        DepList rangeDeps = this.rangeDeps.computeTxnIdsWithFlags(key);
        int count = Math.min(1, keyDeps.size()) + Math.min(1, rangeDeps.size());
        MergeFewDisjointSortedListsCursor<TxnId, DepList> cursor = new MergeFewDisjointSortedListsCursor<>(count);
        if (keyDeps.size() > 0)
            cursor.add(keyDeps);
        if (rangeDeps.size() > 0)
            cursor.add(rangeDeps);
        cursor.init();
        return cursor;
    }

    public Deps with(Deps that)
    {
        return select(this, that,this.keyDeps.with(that.keyDeps), this.rangeDeps.with(that.rangeDeps));
    }

    public Deps with(Predicate<TxnId> include)
    {
        return without(include.negate());
    }

    public Deps without(Predicate<TxnId> remove)
    {
        return select(this.keyDeps.without(remove), this.rangeDeps.without(remove));
    }

    public Deps without(Deps that)
    {
        return select(this.keyDeps.without(that.keyDeps), this.rangeDeps.without(that.rangeDeps));
    }

    private Deps select(KeyDeps newKeyDeps, RangeDeps newRangeDeps)
    {
        return select(this, null, newKeyDeps, newRangeDeps);
    }

    private static Deps select(Deps v1, Deps v2, KeyDeps newKeyDeps, RangeDeps newRangeDeps)
    {
        if (newKeyDeps == v1.keyDeps && newRangeDeps == v1.rangeDeps)
            return v1;
        if (v2 != null && newKeyDeps == v2.keyDeps && newRangeDeps == v2.rangeDeps)
            return v2;
        return new Deps(newKeyDeps, newRangeDeps);
    }

    public PartialDeps intersecting(Participants<?> participants)
    {
        return new PartialDeps(participants, keyDeps.intersecting(participants), rangeDeps.intersecting(participants));
    }

    public boolean covers(Unseekables<?> participants)
    {
        return true;
    }

    public boolean covers(RoutingKey participant)
    {
        return true;
    }

    public boolean isEmpty()
    {
        return keyDeps.isEmpty() && rangeDeps.isEmpty();
    }

    public int txnIdCount()
    {
        return keyDeps.txnIdCount() + rangeDeps.txnIdCount();
    }

    public TxnId txnId(int index)
    {
        return applyToIndex(index, KeyOrRangeDeps::txnId);
    }

    public List<TxnId> txnIds()
    {
        return new AbstractList<>()
        {
            @Override
            public TxnId get(int index) { return txnId(index); }
            @Override
            public int size()
            {
                return txnIdCount();
            }
        };
    }

    public Deps intersectStable(Deps that, TxnId until)
    {
        return new Deps(keyDeps.withTxnIds(intersectStable(keyDeps.txnIds, that.keyDeps.txnIds, until)),
                        rangeDeps.withTxnIds(intersectStable(rangeDeps.txnIds, that.rangeDeps.txnIds, until)));
    }

    static TxnId[] intersectStable(TxnId[] keep, TxnId[] intersectStable, TxnId until)
    {
        if (keep.length == 0)
            return keep;

        int updateEnd = keep.length;
        if (keep[updateEnd - 1].compareTo(until) >= 0)
        {
            updateEnd = Arrays.binarySearch(keep, until);
            if (updateEnd < 0) updateEnd = -1 - updateEnd;
        }
        return SortedArrays.linearUpdate(keep, 0, updateEnd, keep.length, intersectStable, 0, intersectStable.length, TxnId::compareTo, TxnId::propagateUnstable, TxnId[]::new);
    }

    public int indexOf(TxnId txnId)
    {
        switch (txnId.domain())
        {
            default: throw new UnhandledEnum(txnId.domain());
            case Key:
            {
                Invariants.require(managesExecution(txnId));
                return keyDeps.indexOf(txnId);
            }
            case Range:
            {
                int index = rangeDeps.indexOf(txnId);
                return index < 0 ? -1 : keyDeps.txnIdCount() + index;
            }
        }
    }

    public Participants<?> participants(TxnId txnId)
    {
        return applyToId(txnId, KeyOrRangeDeps::participants);
    }

    public Participants<?> participants(int index)
    {
        return applyToIndex(index, KeyOrRangeDeps::participants);
    }

    public boolean isStable(int index)
    {
        return !applyToIndex(index, KeyOrRangeDeps::txnIdWithFlags).is(UNSTABLE);
    }

    /**
     * @return true iff {@code txnId} is a stable dependency for all of {@code participants} (so true if there are none)
     */
    public boolean isStableDep(TxnId txnId, Unseekables<?> participants)
    {
        if (participants.isEmpty())
            return true;

        int index = indexOf(txnId);
        // TODO (desired): don't construct participants
        return index >= 0 && isStable(index) && participants(index).containsAll(participants);
    }

    private <T> T applyToIndex(int index, IndexedFunction<KeyOrRangeDeps, T> apply)
    {
        int keyDepsLimit = keyDeps.txnIdCount();
        if (index < keyDepsLimit)
            return apply.apply(keyDeps, index);
        index -= keyDepsLimit;

        return apply.apply(rangeDeps, index);
    }

    private <T> T applyToId(TxnId txnId, BiFunction<KeyOrRangeDeps, TxnId, T> apply)
    {
        return applyToId(txnId, apply, (d, id, f) -> f.apply(d, id));
    }

    private <P, T> T applyToId(TxnId txnId, P p, TriFunction<KeyOrRangeDeps, TxnId, P, T> apply)
    {
        switch (txnId.domain())
        {
            default: throw new UnhandledEnum(txnId.domain());
            case Key:
                Invariants.require(managesExecution(txnId));
                return apply.apply(keyDeps, txnId, p);
            case Range:
                return apply.apply(rangeDeps, txnId, p);
        }
    }

    public Participants<?> intersecting(Participants<?> participants, Predicate<TxnId> txnIds)
    {
        RoutingKeys selectKeys = keyDeps.participants(txnIds);
        Ranges selectRanges = rangeDeps.participants(txnIds);
        return participants.intersecting(selectKeys, Minimal)
                           .with((Participants) participants.intersecting((Unseekables<?>) selectRanges, Minimal));
    }

    // NOTE: filter only applied to keyDeps
    public void forEachUniqueTxnId(Ranges ranges, Consumer<TxnId> forEach)
    {
        keyDeps.forEachUniqueTxnId(ranges, forEach);
        rangeDeps.forEachUniqueTxnId(ranges, forEach);
    }

    public static <C, T1> Deps merge(C collection, int size, IndexedFunction<C, T1> getter1, Function<T1, Deps> getter2)
    {
        return new Deps(KeyDeps.merge(collection, size, getter1, getter2, deps -> deps.keyDeps),
                        RangeDeps.merge(collection, size, getter1, getter2, deps -> deps.rangeDeps));
    }

    @Override
    public String toString()
    {
        return keyDeps + ", " + rangeDeps;
    }

    @Override
    public boolean equals(Object that)
    {
        return this == that || (that instanceof Deps && equals((Deps)that));
    }

    public boolean equals(Deps that)
    {
        return that != null && this.keyDeps.equals(that.keyDeps) && this.rangeDeps.equals(that.rangeDeps);
    }

    public @Nullable TxnId maxTxnId()
    {
        TxnId maxKeyDep = keyDeps.isEmpty() ? null : keyDeps.txnId(keyDeps.txnIdCount() - 1);
        TxnId maxRangeDep = rangeDeps.isEmpty() ? null : rangeDeps.txnId(rangeDeps.txnIdCount() - 1);
        return TxnId.nonNullOrMax(maxKeyDep, maxRangeDep);
    }

    public TxnId maxTxnId(@Nullable TxnId orElse)
    {
        return TxnId.nonNullOrMax(maxTxnId(), orElse);
    }

    public @Nullable TxnId minTxnId()
    {
        TxnId minKeyDep = keyDeps.isEmpty() ? null : keyDeps.txnId(0);
        TxnId minRangeDep = rangeDeps.isEmpty() ? null : rangeDeps.txnId(0);
        return TxnId.nonNullOrMin(minKeyDep, minRangeDep);
    }

    public @Nullable TxnId minTxnId(Range range, @Nullable TxnId orElse)
    {
        TxnId minKeyDep = keyDeps.minTxnId(range, orElse);
        TxnId minRangeDep = rangeDeps.minTxnId(range, orElse);
        return TxnId.nonNullOrMin(minKeyDep, minRangeDep);
    }

    public @Nullable TxnId maxTxnId(Range range, @Nullable TxnId orElse)
    {
        TxnId maxKeyDep = keyDeps.maxTxnId(range, orElse);
        TxnId maxRangeDep = rangeDeps.maxTxnId(range, orElse);
        return TxnId.nonNullOrMax(maxKeyDep, maxRangeDep);
    }

    public TxnId minTxnId(TxnId orElse)
    {
        return TxnId.nonNullOrMin(minTxnId(), orElse);
    }

    public Deps markUnstableBefore(TxnId txnId)
    {
        if (minTxnId(txnId).compareTo(txnId) >= 0)
            return this;

        KeyDeps keyDeps = this.keyDeps.markUnstableBefore(txnId);
        RangeDeps rangeDeps = this.rangeDeps.markUnstableBefore(txnId);
        return new Deps(keyDeps, rangeDeps);
    }

    @Override
    public int hashCode()
    {
        throw new UnsupportedOperationException();
    }
}
