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

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import accord.local.Node.Id;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.utils.DefaultRandom;

/** the relation gene's draws, partner choice, anchors and text form (Track A R55; see {@link Relations}) */
public class RelationsTest
{
    /** ops' keys and kinds; nothing issued */
    static ScheduleContext context(int[][] keys, boolean[] writes)
    {
        return new ScheduleContext()
        {
            @Override public int txnCount() { return keys.length; }
            @Override public TxnId txnId(int op) { return null; }
            @Override public List<Shard> shards(int op) { return List.of(); }
            @Override public Id coordinator(int op) { return new Id(op + 1); }
            @Override public List<Shard> keyShards() { return List.of(); }
            @Override public boolean notifyClient(int op, java.util.function.Predicate<Id> reachable) { return false; }
            @Override public boolean giveUpIfUnknown(int op, java.util.function.Predicate<Id> reachable) { return false; }
            @Override public boolean isComplete(int op) { return false; }
            @Override public double maxRunCpuSeconds() { return 1; }
            @Override public int[] keys(int op) { return keys[op]; }
            @Override public boolean isWrite(int op) { return writes[op]; }
        };
    }

    @Test
    public void offByDefault()
    {
        Schedule s = Schedule.random(new DefaultRandom(1), 3, new Schedule.Options());
        Assertions.assertFalse(Relations.on(s));
        Assertions.assertFalse(s.toText().contains("relation"));
    }

    @Test
    public void weights()
    {
        Schedule s = Schedule.random(new DefaultRandom(1), 3, new Schedule.Options().set("relLateBlindDecided=0.6,relLateBlindAccepted=0.5,relEarlyAboveDep=0.3"));
        float[] w = new Relations(s, context(new int[][] { { 0 } }, new boolean[] { true }), new TreeMap<>()).weights();
        Assertions.assertEquals(0.2f, w[0], 1e-5);
        Assertions.assertEquals(0.8f * 0.6f / 1.4f, w[1], 1e-5);
        // a focus run: one value 0.6, NONE 0.3, the others 0.1 in all
        int focus = 0;
        for (int seed = 0 ; seed < 400 ; ++seed)
        {
            s.levelsSeed = seed;
            s.relFocusChance = 0.25f;
            float[] f = new Relations(s, context(new int[][] { { 0 } }, new boolean[] { true }), new TreeMap<>()).weights();
            float max = 0, sum = 0;
            for (float v : f) { sum += v; max = Math.max(max, v); }
            Assertions.assertEquals(1f, sum, 1e-4);
            if (max >= 0.6f - 1e-5) { ++focus; Assertions.assertEquals(0.3f, f[0], 1e-5); }
        }
        Assertions.assertEquals(100, focus, 30);
    }

    @Test
    public void partnersAndAnchors()
    {
        // op 0..4 on keys; op 2 and 3 reads (two reads never conflict)
        int[][] keys = { { 1 }, { 1, 2 }, { 2 }, { 1 }, { 3 } };
        boolean[] writes = { true, true, false, false, true };
        Map<String, Integer> values = new TreeMap<>();
        for (int seed = 0 ; seed < 300 ; ++seed)
        {
            Schedule s = Schedule.random(new DefaultRandom(seed), keys.length, new Schedule.Options().set("coordinatorCrashChance=1,relLateBlindDecided=0.15,relLateBlindAccepted=0.15,relEarlyAboveDep=0.15,relEarlyAboveBlindDecides=0.15,relEarlyCommittedBlind=0.15,relBridge=0.15,relPrivilegedBlind=0.15,relContrast=0.5"));
            String text = s.toText();
            Assertions.assertTrue(text.contains("relations "), text);
            Assertions.assertEquals(text, Schedule.parse(text).toText());
            Relations r = new Relations(s, context(keys, writes), new TreeMap<>());
            r.compute();
            for (Relations.Request q : r.requests)
            {
                values.merge(q.value + (q.voidReason != null ? " void" : ""), 1, Integer::sum);
                Assertions.assertNotEquals(Relations.Value.NONE, q.value);
                if (q.voidReason != null) { Assertions.assertEquals(-1, q.partner); continue; }
                int p = q.partner;
                Assertions.assertTrue(q.value.late() ? p > q.x : p < q.x, q.toString());
                Assertions.assertTrue(writes[p] || writes[q.x], q.toString());
                boolean shares = false;
                for (int k : keys[p]) shares |= k == keys[q.x][q.k];
                Assertions.assertTrue(shares, q.toString());
                if (q.anchor != null) Assertions.assertEquals(p, r.anchors.get(q.label).op, q.toString());
                if (q.value.needsThird())
                {
                    int z = q.third;
                    Assertions.assertTrue(z >= 0 && z != p && z != q.x && (q.value == Relations.Value.BRIDGE ? z > q.x && z < p : z > q.x), q.toString());
                    Assertions.assertTrue(writes[z] || writes[p], q.toString());
                }
                else Assertions.assertEquals(-1, q.third, q.toString());
            }
            // every anchor a gene sets is on an earlier op than the coordinator it holds (no cycles)
            for (Map.Entry<String, RoundEngine.Anchor> e : r.anchors.entrySet())
                if (e.getKey().endsWith(".COORD"))
                    Assertions.assertTrue(e.getValue().op < Integer.parseInt(e.getKey().substring(1, e.getKey().indexOf('.'))), e.toString());
        }
        for (Relations.Value v : Relations.Value.values())
        {
            if (v == Relations.Value.NONE) continue;
        {
            Assertions.assertTrue(values.getOrDefault(v.toString(), 0) > 0, values.toString());
            Assertions.assertTrue(values.getOrDefault(v + " void", 0) > 0, values.toString());
        }
        }
    }

    @Test
    public void holds()
    {
        Assertions.assertTrue(Relations.holds(Schedule.random(new DefaultRandom(1), 3, new Schedule.Options()), new TreeMap<>()).isEmpty());
        int prev = 0, all = 0, n = 0;
        for (int seed = 0 ; seed < 200 ; ++seed)
        {
            Schedule s = Schedule.random(new DefaultRandom(seed), 3, new Schedule.Options().set("coordinatorCrashChance=1,secondRecoveryChance=1,holdChance=1"));
            String text = s.toText();
            Assertions.assertTrue(text.contains("holds 1.0 0.2,0.6,0.2 0.3"), text);
            Assertions.assertEquals(text, Schedule.parse(text).toText());
            java.util.Set<String> labels = new java.util.HashSet<>();
            int recs = 0;
            for (Schedule.FlowGenes f : s.flows) { labels.add(f.label()); if (f.type == Schedule.FlowType.REC) ++recs; }
            List<Relations.Hold> holds = Relations.holds(Schedule.parse(text), new TreeMap<>());
            Assertions.assertEquals(recs, holds.size());
            for (Relations.Hold h : holds)
            {
                Assertions.assertTrue(labels.contains(h.holder), h.toString());
                Assertions.assertTrue(h.holder.startsWith("T" + h.releaseOp + '.') && !h.holder.equals(h.releaseFlow) && h.releaseFlow.equals(h.name), h.toString());
                if (!h.holder.endsWith("COORD")) ++prev;
                if (h.all) ++all;
                ++n;
            }
        }
        Assertions.assertTrue(prev > 0, "previous recovery holders");
        Assertions.assertEquals(0.3, all / (double) n, 0.08);
    }

    /** R74: the fetch release and invalidation holders are drawn, and round-trip through the text */
    @Test
    public void holdReleaseAndInvalidationHolders()
    {
        int fetch = 0, inv = 0, n = 0;
        for (int seed = 0 ; seed < 200 ; ++seed)
        {
            Schedule s = Schedule.random(new DefaultRandom(seed), 3, new Schedule.Options().set("coordinatorCrashChance=1,secondRecoveryChance=1,holdChance=1,holdReleaseWeights=0.5/0.5,holdInvalidationChance=0.4"));
            String text = s.toText();
            Assertions.assertTrue(text.contains("holds 1.0 0.2,0.6,0.2 0.3 release=0.5,0.5 inv=0.4"), text);
            Assertions.assertEquals(text, Schedule.parse(text).toText());
            for (Relations.Hold h : Relations.holds(Schedule.parse(text), new TreeMap<>()))
            {
                if (h.afterFetch) ++fetch;
                if (h.invalidation) { ++inv; Assertions.assertEquals("T" + h.releaseOp + ".INVALIDATION", h.holder); }
                ++n;
            }
        }
        Assertions.assertTrue(fetch > n / 4 && fetch < 3 * n / 4, fetch + " of " + n);
        Assertions.assertTrue(inv > n / 5 && inv < 3 * n / 5, inv + " of " + n);
        // (off by default: R56's text and holds)
        Schedule s = Schedule.random(new DefaultRandom(7), 3, new Schedule.Options().set("coordinatorCrashChance=1,secondRecoveryChance=1,holdChance=1"));
        Assertions.assertFalse(s.toText().contains("release=") || s.toText().contains("inv="));
        for (Relations.Hold h : Relations.holds(s, new TreeMap<>())) Assertions.assertFalse(h.afterFetch || h.invalidation);
    }

    /** the relation gene's runs replay from their materialised schedules (R63: its anchors were written as explicit genes, so the replay found them taken) */
    @Test
    public void materialisedReplays()
    {
        accord.test.impl.directed.DirectedBurn.configure();
        String params = "late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,neitherQuorum=true,seqHeadRank=true,"
                        + "placeAwayFromCoords=true,homeCoordChance=0.25,seqOlderFirst=0.75,seqClock=TAIL,seqFate=TOTAL,idle=JUMP,crashModel=RUN,holdChance=0.3,"
                        + "laws=coordinatorCrashChance:0.2/0.55/0.9+recCrashSuccessorOnly:0.5+crossCrash:0.5+fateSharedShare:0.1/0.35/0.6"
                        + "+relLateBlindDecided:0.1/0.3/0.5+relLateBlindAccepted:0.05/0.2/0.3+relEarlyAboveDep:0.05/0.15/0.3+relEarlyAboveBlindDecides:0.05/0.1/0.2"
                        + "+relBridge:0.05/0.1/0.2+relPrivilegedBlind:0/0.05/0.1";
        accord.test.impl.directed.DirectedBurn.assertLevelsMaterialised(Long.getLong("relations.materialise.seed", 1L), "-keys 1 -ops 2-3 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 60 -director schedule -schedule-params " + params, 24);
    }

    @Test
    public void explicitGene()
    {
        Schedule s = Schedule.random(new DefaultRandom(3), 4, new Schedule.Options().set("coordinatorCrashChance=1"));
        Schedule.FlowGenes rec = null;
        for (Schedule.FlowGenes f : s.flows) if (f.type == Schedule.FlowType.REC && f.op == 1) rec = f;
        Assertions.assertNotNull(rec);
        s.relationGenes.put(rec.label() + ":0", "LATE_BLIND_DECIDED/ONE T3");
        String text = s.toText();
        Assertions.assertTrue(text.contains("relation " + rec.label() + " 0 LATE_BLIND_DECIDED/ONE T3"), text);
        Schedule t = Schedule.parse(text);
        Assertions.assertEquals(text, t.toText());
        Relations r = new Relations(t, context(new int[][] { { 1 }, { 1 }, { 1 }, { 1 } }, new boolean[] { true, true, true, true }), new TreeMap<>());
        r.compute();
        Relations.Request q = r.requests.get(0);
        Assertions.assertEquals(3, q.partner);
        Assertions.assertEquals("ONE", q.spread);
        Assertions.assertEquals("T3/CM:d:ONE:any", r.anchors.get(rec.label()).spec());
        Assertions.assertEquals("T1/PA:s:NONE:any", r.anchors.get("T3.COORD").spec().replace("T1/PA:d:ONE:any", "T1/PA:s:NONE:any"));
    }
}
