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

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import accord.test.impl.directed.schedule.Mutations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every mutation operator enabled at the schedule director's defaults changes behaviour ({@link OperatorEffect}), at
 * 1 or 2 keys, unless it is listed in {@link OperatorEffect#INERT}; and a listed operator stays (nearly) inert at both,
 * so that a new inert operator (or gene) fails fast and the listing stays honest (R-simplify.md P3). Run in a JVM of
 * its own, as it applies {@link FaultBench} configurations; 30 genomes x 3 tries per operator and keys setting.
 */
public class OperatorEffectTest
{
    // the burn test's protocol configuration, before anything uses it (tests share a JVM fork in any order)
    static { accord.test.impl.directed.DirectedBurn.configure(); }

    @Test
    public void enabledOperatorsChangeBehaviour() throws IOException, InterruptedException
    {
        Map<String, int[]> k1 = run(Fingerprint.NARROW), k2 = run(Fingerprint.NARROW_2_KEYS);
        List<String> failed = new ArrayList<>();
        for (Mutations.Operator op : Mutations.Operator.values())
        {
            int[] a = k1.get(op.name()), b = k2.get(op.name());
            boolean enabled = a[0] > 0 || b[0] > 0;
            if (OperatorEffect.INERT.containsKey(op))
            {
                if (!enabled) failed.add(op + " is listed as inert but not enabled at the defaults (remove the listing)");
                for (int[] r : new int[][] { a, b })
                    if (r[2] > OperatorEffect.INERT_TOLERANCE * r[1])
                        failed.add(op + " is listed as inert but changed " + r[2] + " of " + r[1] + " children (it reads a live gene now: remove the listing)");
            }
            else if (enabled && a[2] + b[2] == 0)
            {
                failed.add(op + " is enabled at the defaults but changed none of " + (a[1] + b[1]) + " children (it edits genes no engine reads: fix it, disable it, or list it in OperatorEffect.INERT with the genes)");
            }
        }
        assertTrue(failed.isEmpty(), String.join("; ", failed));
    }

    /** @return per operator {enabled (weight > 0), applied, changed} */
    private static Map<String, int[]> run(String options) throws IOException, InterruptedException
    {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        List<String> command = new ArrayList<>(List.of(java, "-Xmx1g", "-cp", System.getProperty("java.class.path"), OperatorEffect.class.getName(),
                                                       "-genomes", "30", "-tries", "3"));
        command.addAll(List.of((options + " -director schedule").trim().split("\\s+")));
        Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        Map<String, int[]> out = new LinkedHashMap<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8)))
        {
            String line;
            while ((line = reader.readLine()) != null)
            {
                if (!line.startsWith("OPERATOR ")) continue;
                String[] f = line.split(" ");
                out.put(f[1], new int[] { Float.parseFloat(f[2]) > 0 ? 1 : 0, Integer.parseInt(f[3]), Integer.parseInt(f[4]) });
            }
        }
        assertTrue(process.waitFor(10, TimeUnit.MINUTES), "OperatorEffect did not complete");
        assertEquals(0, process.exitValue(), "OperatorEffect failed");
        assertEquals(Mutations.Operator.values().length, out.size(), "OperatorEffect reported " + out.size() + " operators");
        return out;
    }
}
