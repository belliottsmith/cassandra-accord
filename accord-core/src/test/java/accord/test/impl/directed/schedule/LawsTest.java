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

    @Test
    public void fateModesShareKeys()
    {
        Schedule s = Schedule.random(new DefaultRandom(3), 2, new Schedule.Options());
        Assertions.assertEquals("T0.COORD/PA#0", s.drawKey("T0.COORD/PA#0"));
        s.fateSharedShare = 1f;
        Schedule.RoundGenes pa = s.drawnRoundGenes("T0.COORD/PA#0", Levels.RoundKind.PRE_ACCEPT), cm = s.drawnRoundGenes("T0.COORD/CM#0", Levels.RoundKind.COMMIT);
        Assertions.assertEquals(pa.cutSeed, cm.cutSeed);
        Assertions.assertEquals(pa.fate, cm.fate);
        java.util.function.Function<java.util.List<Schedule.Segment>, String> text = seq -> seq.stream().map(Schedule.Segment::toText).collect(java.util.stream.Collectors.joining(","));
        Assertions.assertEquals(text.apply(s.drawnSequence("T0.COORD/CM#0", Levels.RoundKind.COMMIT)), text.apply(s.drawnSequence("T0.COORD/CM#1", Levels.RoundKind.COMMIT)));
        Assertions.assertNotEquals(cm.cutSeed, s.drawnRoundGenes("T1.COORD/CM#0", Levels.RoundKind.COMMIT).cutSeed);
        Assertions.assertEquals("x:y/PA", s.drawKey("x:y/PA"));
        s.fateSharedShare = 0f; s.fateFinalShare = 1f;
        Assertions.assertEquals("T0.REC1/final", s.drawKey("T0.REC1/AP#0"));
        Assertions.assertEquals("T0.REC1/final", s.drawKey("T0.REC1/CM#2"));
        Assertions.assertEquals("T0.REC1/BR#0", s.drawKey("T0.REC1/BR#0"));
        // shares: a run's flows split by their keyed draws
        s.fateSharedShare = 0.4f; s.fateFinalShare = 0.3f;
        int[] n = new int[3];
        for (int op = 0 ; op < 3000 ; ++op) n[s.fateMode("T" + op + ".COORD").ordinal()]++;
        Assertions.assertEquals(0.4, n[Schedule.FateMode.SHARED.ordinal()] / 3000.0, 0.03);
        Assertions.assertEquals(0.3, n[Schedule.FateMode.FINAL.ordinal()] / 3000.0, 0.03);
        String scheduleText = s.toText();
        Assertions.assertTrue(scheduleText.contains("fateModes 0.4 0.3"), scheduleText);
        Assertions.assertEquals(scheduleText, Schedule.parse(scheduleText).toText());
        // SPLIT: the ballot rounds share one key, Apply another, the others their own; with a split share, the flows
        // that were SHARED or FINAL stay so (its interval follows FINAL's)
        s.fateSharedShare = 0f; s.fateFinalShare = 0f; s.fateSplitShare = 1f;
        for (String k : new String[] { "T0.REC1/BR#0", "T0.REC1/AC#1", "T0.REC1/CM#0", "T0.COORD/PA#0" })
            Assertions.assertEquals(k.substring(0, k.indexOf('/')) + "/ballot", s.drawKey(k));
        Assertions.assertEquals("T0.REC1/final", s.drawKey("T0.REC1/AP#0"));
        Assertions.assertEquals("T0.WAITING1/CHECK_STATUS#0", s.drawKey("T0.WAITING1/CHECK_STATUS#0"));
        Schedule.RoundGenes br = s.drawnRoundGenes("T0.REC1/BR#0", Levels.RoundKind.RECOVER), stable = s.drawnRoundGenes("T0.REC1/CM#1", Levels.RoundKind.COMMIT);
        Assertions.assertEquals(br.cutSeed, stable.cutSeed);
        Assertions.assertNotEquals(br.cutSeed, s.drawnRoundGenes("T0.REC1/AP#0", Levels.RoundKind.APPLY).cutSeed);
        s.fateSharedShare = 0.4f; s.fateFinalShare = 0.3f; s.fateSplitShare = 0.2f;
        int[] m = new int[4];
        for (int op = 0 ; op < 3000 ; ++op)
        {
            Schedule.FateMode mode = s.fateMode("T" + op + ".COORD");
            m[mode.ordinal()]++;
            s.fateSplitShare = 0f;
            Schedule.FateMode without = s.fateMode("T" + op + ".COORD");
            s.fateSplitShare = 0.2f;
            Assertions.assertEquals(mode == Schedule.FateMode.SPLIT ? Schedule.FateMode.FRESH : mode, without);
        }
        Assertions.assertEquals(0.2, m[Schedule.FateMode.SPLIT.ordinal()] / 3000.0, 0.03);
        scheduleText = s.toText();
        Assertions.assertTrue(scheduleText.contains("fateModes 0.4 0.3 0.2"), scheduleText);
        Assertions.assertEquals(scheduleText, Schedule.parse(scheduleText).toText());
    }
}
