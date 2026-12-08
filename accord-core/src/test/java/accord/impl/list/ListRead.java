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

package accord.impl.list;

import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import accord.local.SafeCommandStore;
import accord.primitives.Participants;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.utils.async.AsyncChain;
import accord.utils.Timestamped;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.Data;
import accord.api.Key;
import accord.api.Read;
import accord.local.CommandStore;
import accord.primitives.Range;
import accord.primitives.Seekable;
import accord.primitives.Seekables;
import accord.api.AsyncExecutor;
import accord.utils.async.AsyncChains;

import static accord.primitives.Routables.Slice.Minimal;

public class ListRead implements Read
{
    private static final Logger logger = LoggerFactory.getLogger(ListRead.class);

    private final Function<? super CommandStore, AsyncExecutor> executor;
    public final boolean isEphemeralRead;
    public final Seekables<?, ?> userReadKeys; // those only to be returned to user
    public final Seekables<?, ?> keys; // those including necessary for writes

    public ListRead(Function<? super CommandStore, AsyncExecutor> executor, boolean isEphemeralRead, Seekables<?, ?> userReadKeys, Seekables<?, ?> keys)
    {
        this.executor = executor;
        this.isEphemeralRead = isEphemeralRead;
        this.userReadKeys = userReadKeys;
        this.keys = keys;
    }

    @Override
    public Seekables<?, ?> keys()
    {
        return keys;
    }

    @Override
    public AsyncChain<Data> read(SafeCommandStore safeStore, Seekable key, Timestamp executeAt)
    {
        if (key == null)
            return AsyncChains.success(new ListData());

        ListStore s = (ListStore)safeStore.dataStore();
        logger.trace("submitting READ on {} at {} key:{}", s.node, executeAt, key);
        // take what the read needs from the SafeCommandStore here, inside the task in which it is valid: the chain may run
        // later, as another store task or (with the directed harness's timed data store) on the node's scheduler after a delay
        Ranges unavailable = safeStore.unsafeToReadAt(executeAt);
        return executor.apply(safeStore.commandStore()).chain(() -> {
            ListData result = new ListData();
            switch (key.domain())
            {
                default: throw new AssertionError();
                case Key:
                    if (!keys.contains((Key)key))
                        throw new IllegalArgumentException("Attempted to read key " + key + " which is outside of the expected range " + keys);
                    Timestamped<int[]> data = s.get(unavailable, executeAt, (Key)key, false);
                    logger.trace("READ on {} at {} key:{} -> {}", s.node, executeAt, key, data);
                    result.put((Key)key, data);
                    break;
                case Range:
                    if (!keys.containsAll(Ranges.single((Range)key)))
                        throw new IllegalArgumentException("Attempted to read range " + key + " which is outside of the expected range " + keys);
                    for (Map.Entry<Key, Timestamped<int[]>> e : s.get(unavailable, executeAt, (Range)key))
                        result.put(e.getKey(), e.getValue());
            }
            return result;
        });
    }

    @Override
    public AsyncChain<Data> readDirect(CommandStore unsafeStore, Seekable key, Timestamp executeAt)
    {
        if (key == null)
            return AsyncChains.success(new ListData());
        
        ListStore s = (ListStore)unsafeStore.unsafeGetDataStore();
        logger.trace("submitting READ on {} at {} key:{}", unsafeStore.node(), executeAt, key);
        return executor.apply(unsafeStore).chain(() -> {
            Ranges unavailable = unsafeStore.unsafeGetRangesForEpoch().allAt(executeAt.epoch())
                                            .without(unsafeStore.unsafeGetSafeToRead().lowerEntry(executeAt).getValue());
            ListData result = new ListData();
            switch (key.domain())
            {
                default: throw new AssertionError();
                case Key:
                    if (!keys.contains((Key)key))
                        throw new IllegalArgumentException("Attempted to read key " + key + " which is outside of the expected range " + keys);
                    Timestamped<int[]> data = s.get(unavailable, executeAt, (Key)key, true);
                    logger.trace("READ on {} at {} key:{} -> {}", s.node, executeAt, key, data);
                    result.put((Key)key, data);
                    break;
                case Range:
                    if (!keys.containsAll(Ranges.single((Range)key)))
                        throw new IllegalArgumentException("Attempted to read range " + key + " which is outside of the expected range " + keys);
                    for (Map.Entry<Key, Timestamped<int[]>> e : s.get(unavailable, executeAt, (Range)key))
                        result.put(e.getKey(), e.getValue());
            }
            return result;
        });
    }

    @Override
    public Read slice(Ranges ranges)
    {
        return new ListRead(executor, isEphemeralRead, userReadKeys.slice(ranges, Minimal), keys.slice(ranges, Minimal));
    }

    @Override
    public Read intersecting(Participants<?> participants)
    {
        return new ListRead(executor, isEphemeralRead, userReadKeys.intersecting(participants, Minimal), keys.intersecting(participants, Minimal));
    }

    @Override
    public Read merge(Read other)
    {
        return new ListRead(executor, isEphemeralRead, ((Seekables) userReadKeys).with(((ListRead)other).userReadKeys), ((Seekables)keys).with(((ListRead)other).keys));
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ListRead listRead = (ListRead) o;
        return isEphemeralRead == listRead.isEphemeralRead
               && Objects.equals(userReadKeys, listRead.userReadKeys)
               && Objects.equals(keys, listRead.keys);
    }

    @Override
    public int hashCode()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public String toString()
    {
        return keys.toString();
    }
}
