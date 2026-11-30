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

import accord.burn.BurnTestBase;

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
        BurnTestBase.configure();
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
            assertTrue(summary.contains("detected 1/1"), summary);
            assertTrue(compare.contains("UNSEEN directed") && compare.contains("HELDOUT2 directed"), compare);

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
