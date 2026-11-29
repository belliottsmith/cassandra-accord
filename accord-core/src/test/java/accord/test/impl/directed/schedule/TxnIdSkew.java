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

import accord.local.Node;
import accord.test.impl.directed.DirectedUniqueTimes;

/**
 * TxnId skew under LEVELS (see {@link Schedule.Options#txnIdSkewWeights}): wraps the scenario's timestamp policy, adding
 * to each {@code NOW} value a node's keyed offset in [0, scale) (a coordinator's HLC skew), so that TxnId order may
 * differ from the order coordinators send their PreAccepts. Values stay legal: the scenario's value is at least the
 * minimum, and an offset only raises it. Set once the run's schedule is known ({@link #set}); until then, and with
 * scale 0, the scenario's values unchanged.
 */
public final class TxnIdSkew implements DirectedUniqueTimes.Policy
{
    private final DirectedUniqueTimes.Policy inner;
    private long seed;
    private int scale;

    public TxnIdSkew(DirectedUniqueTimes.Policy inner)
    {
        this.inner = inner;
    }

    /** use the schedule's skew (under LEVELS, its {@link Schedule#txnIdSkew}, keyed by its {@link Schedule#levelsSeed}) */
    public void set(Schedule schedule)
    {
        this.scale = schedule.txnIdSkew;
        this.seed = schedule.levelsSeed;
    }

    /** @return the node's offset */
    public long offset(Node.Id node)
    {
        return scale <= 0 ? 0 : (long) (Schedule.unitOf(Schedule.mix(seed ^ node.id * 0x9E3779B97F4A7C15L ^ 0x5CE3D7L)) * scale);
    }

    @Override
    public long choose(Node.Id node, DirectedUniqueTimes.Kind kind, long greaterThan, long minimum)
    {
        long value = inner.choose(node, kind, greaterThan, minimum);
        return kind == DirectedUniqueTimes.Kind.NOW && scale > 0 ? value + offset(node) : value;
    }
}
