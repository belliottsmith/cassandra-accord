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

import java.util.Arrays;
import java.util.TreeMap;
import java.util.stream.Collectors;

import accord.api.Data;
import accord.api.Key;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.utils.Invariants;
import accord.utils.Timestamped;

public class ListData extends TreeMap<Key, Timestamped<int[]>> implements Data
{
    @Override
    public Data merge(Data data)
    {
        if (data == null || ((ListData)data).isEmpty())
            return this;

        if (isEmpty())
            return data;

        ListData merged = new ListData();
        merged.putAll(this);
        ((ListData)data).forEach((k, v) -> {
            merged.merge(k, v, (a, b) -> a == null ? b : b == null ? a : Timestamped.mergeEqual(a, b, Arrays::equals));
        });
        return merged;
    }

    @Override
    public Data without(Ranges ranges)
    {
        ListData result = new ListData();
        forEach((key, value) -> {
            if (!ranges.contains(key))
                result.put(key, value);
        });
        return result;
    }

    /** (measurement only, FaultFunnels' replica-execution probe) called by {@link #validateReply} when it can detect (safeToReadHlc > 0), with its result; null by default */
    public static java.util.function.BiConsumer<TxnId, Boolean> onValidate;

    @Override
    public boolean validateReply(TxnId txnId, Timestamp executeAt, long safeToReadHlc)
    {
        for (Timestamped<int[]> v : values())
        {
            if (safeToReadHlc > 0 && v.timestamp.uniqueHlc() >= safeToReadHlc)
            {
                if (onValidate != null) onValidate.accept(txnId, false);
                return false;
            }

            Invariants.require(v.timestamp.compareTo(executeAt) < 0, "For %s, read a timestamp (%s) from future (execute at is %s)", txnId, v.timestamp, executeAt);
            Invariants.require(safeToReadHlc == 0 || v.timestamp.hlc() < safeToReadHlc);
        }
        if (safeToReadHlc > 0 && onValidate != null) onValidate.accept(txnId, true);
        return true;
    }

    @Override
    public String toString()
    {
        return entrySet().stream()
                         .map(e -> e.getKey() + "=" + Arrays.toString(e.getValue().data))
                         .collect(Collectors.joining(", ", "{", "}"));
    }
}
