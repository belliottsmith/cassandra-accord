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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.utils.DefaultRandom;

/** {@link Laws}: parsing, the drawn values' ranges, means and shares, the text round trip, and no draws without laws */
public class LawsTest
{
    // the burn test's protocol configuration, before anything uses it (tests share a JVM fork in any order)
    static { accord.test.impl.directed.DirectedBurn.configure(); }

    static final String LAWS = "coordinatorCrashChance:0.2/0.55/0.9+firstRecoveryCrashChance:0/0.015/0.27+handoffCrashChance:0.5/0.75/1"
                               + "+recCrashSuccessorOnly:0.5+crossCrash:0.25+recSameNodeChance:0/0.2+waitingChance:0.3";

    @Test
    public void parseRejects()
    {
        Assertions.assertThrows(IllegalArgumentException.class, () -> Laws.parse("nosuch:0/1"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> Laws.parse("crossCrash:0.2/0.5"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> Laws.parse("coordinatorCrashChance:0.5/0.2/0.9"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> Laws.parse("maxFaults:1/2"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> Laws.parse("waitingChance:0.1+waitingChance:0.2"));
        String text = Laws.parse(LAWS).toText();
        Assertions.assertEquals(text, Laws.parse(text).toText());
        Assertions.assertTrue(Laws.parse(LAWS).has("crossCrash") && !Laws.parse(LAWS).has("faultChance"));
    }

    @Test
    public void drawsWithinLawsAndShares()
    {
        Laws laws = Laws.parse(LAWS);
        DefaultRandom random = new DefaultRandom(7);
        int n = 20000, successor = 0, cross = 0;
        double coord = 0, rec = 0, same = 0;
        for (int i = 0 ; i < n ; ++i)
        {
            Schedule.Options o = new Schedule.Options();
            laws.draw(random, o);
            Assertions.assertTrue(o.coordinatorCrashChance >= 0.2f && o.coordinatorCrashChance <= 0.9f);
            Assertions.assertTrue(o.firstRecoveryCrashChance >= 0 && o.firstRecoveryCrashChance <= 0.27f);
            Assertions.assertTrue(o.handoffCrashChance >= 0.5f && o.handoffCrashChance <= 1f);
            Assertions.assertTrue(o.recSameNodeChance >= 0 && o.recSameNodeChance <= 0.2f);
            Assertions.assertEquals(0.3f, o.waitingChance);
            coord += o.coordinatorCrashChance; rec += o.firstRecoveryCrashChance; same += o.recSameNodeChance;
            if (o.recCrashSuccessorOnly) ++successor;
            if (o.crossCrash) ++cross;
        }
        Assertions.assertEquals(0.55, coord / n, 0.01);
        Assertions.assertEquals(0.095, rec / n, 0.005);
        Assertions.assertEquals(0.1, same / n, 0.005);
        Assertions.assertEquals(0.5, successor / (double) n, 0.02);
        Assertions.assertEquals(0.25, cross / (double) n, 0.02);
    }

    @Test
    public void scheduleTextRoundTripAndMutationOptions()
    {
        Schedule.Options options = new Schedule.Options().set("crashModel=RUN,laws=" + LAWS);
        DefaultRandom random = new DefaultRandom(11);
        for (int i = 0 ; i < 200 ; ++i)
        {
            Schedule s = Schedule.random(random, 2, options);
            Assertions.assertNotNull(s.lawsDrawn);
            String text = s.toText();
            Assertions.assertTrue(text.contains("\nlaws ") || text.startsWith("laws "), text);
            Assertions.assertEquals(text, Schedule.parse(text).toText());
            Schedule.Options drawn = s.options(options);
            Schedule.Options again = new Schedule.Options().set(s.lawsDrawn);
            Assertions.assertEquals(again.coordinatorCrashChance, drawn.coordinatorCrashChance);
            Assertions.assertEquals(again.recCrashSuccessorOnly, drawn.recCrashSuccessorOnly);
        }
    }

    @Test
    public void noLawsNoDraws()
    {
        Schedule.Options options = new Schedule.Options().set("crashModel=RUN");
        for (long seed = 1 ; seed <= 50 ; ++seed)
        {
            Schedule a = Schedule.random(new DefaultRandom(seed), 2, options);
            Schedule b = Schedule.random(new DefaultRandom(seed), 2, options.copy());
            Assertions.assertNull(a.lawsDrawn);
            Assertions.assertEquals(a.toText(), b.toText());
        }
    }
}
