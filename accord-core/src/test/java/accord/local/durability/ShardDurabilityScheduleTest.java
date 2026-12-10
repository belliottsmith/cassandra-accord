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

package accord.local.durability;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.impl.mock.MockCluster;
import accord.primitives.Range;

/**
 * The replicas of a shard take the splits of each wall clock slot evenly staggered, by cycleLength / rf, so that each
 * split is visited every cycle / rf, rather than in consecutive slots.
 */
public class ShardDurabilityScheduleTest
{
    @Test
    void replicasAreEvenlyStaggered()
    {
        try (MockCluster cluster = MockCluster.builder().nodes(3).replication(3).build())
        {
            // for each shard, the cycle offset of each replica by its offset in the shard
            Map<Range, Map<Integer, Integer>> offsets = new HashMap<>();
            int cycleLength = -1, rf = -1;
            for (int i = 1 ; i <= 3 ; ++i)
            {
                ShardDurability.ImmutableView view = cluster.get(i).durability().shards().immutableView();
                while (view.advance())
                {
                    cycleLength = view.cycleLength();
                    rf = view.shard().rf;
                    offsets.computeIfAbsent(view.shard().range, ignore -> new HashMap<>())
                           .put(view.nodeOffset(), view.cycleOffset());
                }
            }

            Assertions.assertFalse(offsets.isEmpty());
            Assertions.assertTrue(cycleLength > rf, "cycleLength=" + cycleLength + ", rf=" + rf);
            for (Map.Entry<Range, Map<Integer, Integer>> e : offsets.entrySet())
            {
                Map<Integer, Integer> byNode = e.getValue();
                Assertions.assertEquals(rf, byNode.size(), e.getKey() + ": " + byNode);
                int base = byNode.get(0);
                Set<Integer> distinct = new HashSet<>();
                for (Map.Entry<Integer, Integer> o : byNode.entrySet())
                {
                    int expect = Math.floorMod(base + (o.getKey() * cycleLength) / rf, cycleLength);
                    Assertions.assertEquals(expect, (int) o.getValue(), e.getKey() + ": " + byNode);
                    distinct.add(o.getValue());
                }
                Assertions.assertEquals(rf, distinct.size(), e.getKey() + ": " + byNode);
            }
        }
    }
}
