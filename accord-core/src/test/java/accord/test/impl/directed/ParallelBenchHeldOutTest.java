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
import java.util.List;

import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ParallelBench reports held-out groups (UNSEEN, HELDOUT2) as group scores only unless -heldout-details true, in its
 * summary and comparison, so that no agent sees their per-configuration results by accident. Tested on made-up
 * configurations and records (no held-out configuration is read). Summaries consult {@link FaultBench}, whose
 * initialisation needs the protocol configured first (as {@link accord.burn.DirectedBurnTest}).
 */
public class ParallelBenchHeldOutTest
{
    static
    {
        DirectedBurn.configure();
    }

    static ParallelBench.Record record(String config, String group, int trial, boolean detected, boolean unattributed)
    {
        ParallelBench.Unit unit = new ParallelBench.Unit(config, "directed", trial, 1, "-keys 1");
        return new ParallelBench.Record(unit, group, 120, detected ? "agreement" : ParallelBench.Record.NOT_DETECTED, detected ? 10 : 120, 1000, 0,
                                        "", "", "", detected ? "DirectedBurn -config " + config + " -genome 1" : "",
                                        unattributed ? FaultBench.UNATTRIBUTED + " " + config : "", "", "");
    }

    static List<ParallelBench.Record> records()
    {
        List<ParallelBench.Record> records = new ArrayList<>();
        for (int trial = 0 ; trial < 2 ; ++trial)
        {
            records.add(record("visible-tuned", FaultBench.Group.TUNED.name(), trial, trial == 0, false));
            records.add(record("secret-unseen", FaultBench.Group.UNSEEN.name(), trial, trial == 0, trial == 0));
            records.add(record("secret-heldout", FaultBench.Group.HELDOUT2.name(), trial, true, false));
        }
        return records;
    }

    static String text(List<String> lines)
    {
        return String.join("\n", lines);
    }

    @Test
    public void heldOutGroupsAreScoresOnly()
    {
        boolean before = ParallelBench.heldoutDetails;
        try
        {
            ParallelBench.heldoutDetails = false;
            String summary = text(ParallelBench.summarise(records(), 120));
            String compare = text(ParallelBench.compare(records(), records(), 120));
            for (String out : new String[] { summary, compare })
            {
                assertFalse(out.contains("secret-"), out);
                assertTrue(out.contains("visible-tuned"), out);
                assertTrue(out.contains(ParallelBench.WITHHELD.trim()), out);
            }
            assertTrue(summary.contains("== UNSEEN") && summary.contains("== HELDOUT2"), summary);
            assertTrue(summary.contains("detected 1/1 (trials 1/2)"), summary);
            assertTrue(summary.contains("detected 1/1 (trials 2/2)"), summary);
            assertTrue(summary.contains("P@15s/60s/120s"), summary);
            assertTrue(compare.contains("UNSEEN directed") && compare.contains("HELDOUT2 directed"), compare);
            assertTrue(compare.contains("trials   2/2   ->   2/2    ratio  1.00  p 1.000"), compare);

            List<String> allHeldout2 = FaultBench.select("@heldout2");
            List<String> hardHeldout2 = FaultBench.select("@heldout2-hard");
            assertEquals(16, allHeldout2.size());
            assertEquals(8, hardHeldout2.size());
            assertTrue(allHeldout2.containsAll(hardHeldout2));

            List<ParallelBench.Record> baseH2 = new ArrayList<>(), candH2 = new ArrayList<>();
            for (String cfg : allHeldout2)
            {
                boolean isHard = hardHeldout2.contains(cfg);
                for (int trial = 0 ; trial < 4 ; ++trial)
                {
                    baseH2.add(record(cfg, FaultBench.Group.HELDOUT2.name(), trial, !isHard, false));
                    candH2.add(record(cfg, FaultBench.Group.HELDOUT2.name(), trial, !isHard || trial < 2, false));
                }
            }
            String h2Summary = text(ParallelBench.summarise(candH2, 120));
            String h2Compare = text(ParallelBench.compare(baseH2, candH2, 120));
            for (String out : new String[] { h2Summary, h2Compare })
            {
                for (String cfg : allHeldout2)
                    assertFalse(out.contains(cfg), out);
                assertTrue(out.contains(ParallelBench.WITHHELD.trim()), out);
            }
            assertTrue(h2Summary.contains("score directed detected 16/16 (trials 48/64)"), h2Summary);
            assertTrue(h2Summary.contains("score HELDOUT2-HARD directed detected 8/8 (trials 16/32)"), h2Summary);
            assertTrue(h2Compare.contains("score HELDOUT2 directed") && h2Compare.contains("trials  32/64  ->  48/64"), h2Compare);
            assertTrue(h2Compare.contains("score HELDOUT2-HARD directed") && h2Compare.contains("trials   0/32  ->  16/32   ratio   inf  p 0.000 *"), h2Compare);

            ParallelBench.heldoutDetails = true;
            assertTrue(text(ParallelBench.summarise(records(), 120)).contains("secret-unseen"));
            assertTrue(text(ParallelBench.compare(records(), records(), 120)).contains("secret-heldout"));
        }
        finally
        {
            ParallelBench.heldoutDetails = before;
        }
    }
}
