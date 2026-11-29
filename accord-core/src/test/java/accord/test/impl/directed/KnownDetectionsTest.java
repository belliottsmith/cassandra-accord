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
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that each of the {@link KnownDetections} still detects its fault, so that we notice (and re-record) a
 * reproducer when a change to the harness alters its behaviour.
 *
 * The detections run in a separate JVM: each applies its {@link FaultBench} configuration, which is global (the
 * {@link accord.api.ProtocolModifiers.Faults}, {@link accord.burn.BurnTestBase#protocolConfig}, and the
 * {@link accord.api.ProtocolModifiers} that {@link FaultBench} configures once on initialisation, which must happen
 * before anything else in the JVM uses them), and so must not affect other tests sharing this JVM.
 */
public class KnownDetectionsTest
{
    @Test
    public void testKnownDetections() throws IOException, InterruptedException
    {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        Process process = new ProcessBuilder(java, "-Xmx1g", "-cp", System.getProperty("java.class.path"), KnownDetections.class.getName())
                          .redirectError(ProcessBuilder.Redirect.DISCARD)
                          .start();

        List<String> outcomes = new ArrayList<>();
        try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8)))
        {
            String line;
            while ((line = out.readLine()) != null)
            {
                if (line.startsWith("KNOWN-DETECTION "))
                {
                    String[] parts = line.split(" ");
                    outcomes.add(parts[parts.length - 2] + ' ' + parts[parts.length - 1]);
                }
            }
        }
        assertTrue(process.waitFor(5, TimeUnit.MINUTES), "KnownDetections did not complete");
        assertEquals(0, process.exitValue(), "KnownDetections failed");
        assertEquals(KnownDetections.ALL.size(), outcomes.size(), "KnownDetections reported " + outcomes);

        List<String> unexpected = new ArrayList<>();
        for (int i = 0 ; i < outcomes.size() ; ++i)
        {
            KnownDetections.Detection detection = KnownDetections.ALL.get(i);
            String[] outcome = outcomes.get(i).split(" ");
            if (!detection.kind.equals(outcome[0]))
                unexpected.add(detection + ": expected " + detection.kind + ", but " + outcome[0]);
            else if (!outcome[1].equals("passed"))
                unexpected.add(detection + ": detects, but is not attributable to its faults: without them, " + outcome[1]);
        }
        assertTrue(unexpected.isEmpty(), () -> "Known detections no longer detect their faults (if the harness changed deliberately, re-record them):\n" + String.join("\n", unexpected));
    }
}
