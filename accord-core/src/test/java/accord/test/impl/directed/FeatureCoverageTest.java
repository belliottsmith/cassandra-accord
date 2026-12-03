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
 * Every live feature is exercised by some {@link Fingerprint} line ({@link FeatureCoverage}): a new option field, or a
 * new value of an enum or boolean one, must be claimed by an item (whose runs change when the field does) or listed as
 * uncovered or defunct with a reason; and a claim that holds only through the generator's stream (no run reads the
 * field with the draws fixed) must be listed as such (FeatureCoverage's read check). The claims are checked in a JVM
 * of its own (as {@link KnownDetectionsTest} runs its detections), since they apply {@link FaultBench}
 * configurations.
 */
public class FeatureCoverageTest
{
    // the burn test's protocol configuration, before anything uses it (tests share a JVM fork in any order)
    static { accord.test.impl.directed.DirectedBurn.configure(); }

    @Test
    public void everyFeatureIsAccounted()
    {
        List<String> problems = FeatureCoverage.unaccounted();
        assertTrue(problems.isEmpty(), "features neither claimed by a FeatureCoverage item nor listed in UNCOVERED or DEFUNCT (add an item, a claim, or a listing with its reason): " + problems);
    }

    @Test
    public void everyClaimHolds() throws IOException, InterruptedException
    {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        Process process = new ProcessBuilder(java, "-Xmx1g", "-cp", System.getProperty("java.class.path"), FeatureCoverage.class.getName())
                          .redirectError(ProcessBuilder.Redirect.DISCARD)
                          .start();
        List<String> failed = new ArrayList<>();
        int claims = 0;
        try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8)))
        {
            String line;
            while ((line = out.readLine()) != null)
            {
                if (line.startsWith("CLAIM ")) ++claims;
                if (line.startsWith("PREFIX-MISMATCH ") || line.startsWith("UNACCOUNTED ") || line.startsWith("READ-PROBLEM ") || (line.startsWith("CLAIM ") && !line.startsWith("CLAIM COVERED ")))
                    failed.add(line);
            }
        }
        assertTrue(process.waitFor(10, TimeUnit.MINUTES), "FeatureCoverage did not complete");
        assertEquals(0, process.exitValue(), "FeatureCoverage failed");
        assertTrue(claims > 100, "FeatureCoverage reported only " + claims + " claims");
        assertTrue(failed.isEmpty(), "FeatureCoverage claims whose runs do not change with the field (inactive or insensitive: pick an active setting or more runs, or list the feature with its reason), or prefixes that are not their line's runs, or read-check problems (a claim no run reads must be listed in GENERATOR or STREAM_ONLY, and a listed one must not be read): " + failed);
    }
}
