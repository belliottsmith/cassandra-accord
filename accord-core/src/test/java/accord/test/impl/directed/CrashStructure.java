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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import accord.test.impl.directed.schedule.Schedule;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.FlowType;

/**
 * (measurement, Track A R50) The planned crash structure of fresh schedules, generation only (nothing is run): per
 * transaction, whether its coordinator crashes (and by which draw), its planned recoveries and which of them crash,
 * whether a crashed recovery has a later planned recovery; per run, the crash genes and how the transactions' crashes
 * combine. For comparing crash models beyond their mean rates. Usage: {@code CrashStructure -arms "A=params|B=params"
 * -runs N [shared ScenarioOptions args]}; the arms use the same seeds.
 */
public final class CrashStructure
{
    public static void main(String[] args)
    {
        String armsText = "base=";
        int runs = 100000;
        long seed = 0xC2A5L;
        StringBuilder shared = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-arms": armsText = args[i + 1]; break;
                case "-runs": runs = Integer.parseInt(args[i + 1]); break;
                case "-seed": seed = Long.decode(args[i + 1]); break;
                default: shared.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        Map<String, Map<String, Long>> counts = new LinkedHashMap<>();
        Map<String, Map<String, Long>> denominators = new LinkedHashMap<>();
        for (String spec : armsText.split("\\|"))
        {
            int eq = spec.indexOf('=');
            String name = eq < 0 ? spec : spec.substring(0, eq), params = eq < 0 ? "" : spec.substring(eq + 1).trim();
            ScenarioOptions options = ScenarioOptions.fromArgs(shared + " -director schedule" + (params.isEmpty() ? "" : " -schedule-params " + params));
            Map<String, Long> c = new TreeMap<>(), d = new TreeMap<>();
            for (int i = 0 ; i < runs ; ++i)
                count(Genome.random(seed + i, options).schedule(), c, d);
            counts.put(name, c);
            denominators.put(name, d);
        }
        System.out.printf("CRASH-STRUCTURE shared%s, %d runs per arm, seed 0x%X (shares of the bracketed denominator)%n", shared, runs, seed);
        System.out.printf("  %-70s", "");
        for (String arm : counts.keySet()) System.out.printf(" %9s", arm);
        System.out.println();
        TreeMap<String, Boolean> keys = new TreeMap<>();
        for (Map<String, Long> c : counts.values()) for (String k : c.keySet()) keys.put(k, true);
        for (String key : keys.keySet())
        {
            String denominator = key.substring(1, key.indexOf(']'));
            System.out.printf("  %-70s", key);
            for (String arm : counts.keySet())
            {
                long n = counts.get(arm).getOrDefault(key, 0L), of = denominators.get(arm).getOrDefault(denominator, 0L);
                System.out.printf(" %9.4f", of == 0 ? 0 : n / (double) of);
            }
            System.out.println();
        }
    }

    private static void inc(Map<String, Long> m, String key)
    {
        m.merge(key, 1L, Long::sum);
    }

    static void count(Schedule schedule, Map<String, Long> c, Map<String, Long> d)
    {
        int txns = 0;
        for (FlowGenes f : schedule.flows) txns = Math.max(txns, f.op + 1);
        String n = "n" + txns;
        inc(d, "run " + n);
        int crashes = 0, crashedCoords = 0, recovered = 0;
        for (int op = 0 ; op < txns ; ++op)
        {
            FlowGenes coord = null;
            java.util.List<FlowGenes> recs = new java.util.ArrayList<>();
            for (FlowGenes f : schedule.flows)
            {
                if (f.op != op) continue;
                if (f.type == FlowType.COORD) coord = f;
                else if (f.type == FlowType.REC) recs.add(f);
            }
            recs.sort((a, b) -> Integer.compare(a.index, b.index));
            String t = "[txn " + n + "] ";
            inc(d, "txn " + n);
            boolean crashed = coord != null && coord.crashAfter >= 0;
            if (crashed) { ++crashes; ++crashedCoords; inc(c, t + "coord crashed"); inc(c, t + "coord crashed by " + coord.crashSource); }
            if (!recs.isEmpty()) ++recovered;
            String shape = (crashed ? "crashed coord" : "live coord") + ", " + recs.size() + " recoveries";
            int recCrashes = 0, lastCrashed = 0, withSuccessor = 0;
            for (int i = 0 ; i < recs.size() ; ++i)
            {
                FlowGenes r = recs.get(i);
                if (r.crashAfter < 0) continue;
                ++crashes; ++recCrashes;
                inc(c, t + "recovery crashes");
                inc(c, t + "recovery crashes, REC" + r.index + " (" + r.crashSource + ")");
                if (i + 1 < recs.size()) { ++withSuccessor; inc(c, t + "recovery crashes with a later planned recovery"); }
                else { ++lastCrashed; inc(c, t + "recovery crashes of the last planned recovery"); }
            }
            if (recCrashes > 0) shape += ", " + recCrashes + " crashed";
            inc(c, t + "shape: " + shape);
            for (int i = 0 ; i < recs.size() ; ++i) inc(c, t + "recoveries planned (count)");
            if (crashed && recs.size() >= 2 && withSuccessor > 0) inc(c, t + "takeover chain: crashed coord, crashed recovery, later recovery");
            if (!crashed && !recs.isEmpty()) inc(c, t + "competing recovery (live coord)");
            if (crashed && recs.isEmpty()) inc(c, t + "crashed coord without a planned recovery");
        }
        String r = "[run " + n + "] ";
        inc(c, r + "crash genes " + Math.min(crashes, 3) + (crashes >= 3 ? "+" : ""));
        inc(c, r + "crashed coordinators " + crashedCoords);
        inc(c, r + "transactions with a planned recovery " + recovered);
    }
}
