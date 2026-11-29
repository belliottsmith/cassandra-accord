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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Replays candidate reproducers (e.g. the {@code reproduce} column of {@link ParallelBench}'s trials) under the
 * schedule director's <em>current</em> defaults, to re-record {@link KnownDetections}: each candidate's genome is run
 * with {@link KnownDetections#NARROW} (or {@link KnownDetections#NARROW_2_KEYS}, by its {@code -keys}) plus
 * {@code -director schedule} and nothing else, then without its configuration's faults (which must pass).
 *
 * Usage: Reproducers -file F [-as-recorded true]: F has a reproducer ({@code DirectedBurn -config C ... -genome G})
 * as its last tab-separated column per line. Prints one {@code REPRO} line per candidate: the configuration, the
 * genome, the outcome, the outcome without faults, and the options. With {@code -as-recorded true}, the candidate's
 * own options are used instead (through {@link ScenarioOptions#reproducerArgs}), as a sanity check. With
 * {@code -nearby N}, a candidate that no longer detects is followed by up to N genomes near it (see {@link #nearby}).
 */
public final class Reproducers
{
    private static final Pattern REPRODUCER = Pattern.compile("-config (\\S+) (.*) -genome (\\S+)");

    private Reproducers() {}

    /** @return the canonical options of the schedule director's current defaults, for the keys of {@code options} */
    static String currentDefaults(String options)
    {
        String base = (options + ' ').contains("-keys 2 ") ? KnownDetections.NARROW_2_KEYS : KnownDetections.NARROW;
        return ScenarioOptions.fromArgs(base + " -director schedule").toArgs().trim();
    }

    /**
     * Try up to {@code tries} genomes near {@code lineage} (one or two schedule or structural mutations, keyed by the
     * lineage) under {@code options}, printing the first that detects and passes without the faults ({@code NEARBY})
     */
    static void nearby(String config, String options, String lineage, int tries)
    {
        accord.utils.RandomSource random = new accord.utils.DefaultRandom(lineage.hashCode() * 31L + config.hashCode());
        for (int i = 0 ; i < tries ; ++i)
        {
            StringBuilder near = new StringBuilder(lineage);
            int steps = random.decide(0.3f) ? 2 : 1;
            for (int j = 0 ; j < steps ; ++j)
                near.append(random.decide(0.7f) ? "/s" : "/m").append(random.nextLong());
            KnownDetections.Detection detection = new KnownDetections.Detection(config, options, near.toString(), null);
            try
            {
                String outcome = detection.run(new DirectedBurn.Result());
                if (outcome.equals("passed")) continue;
                String faultFree = detection.runFaultFree(new DirectedBurn.Result());
                System.out.println("NEARBY\t" + config + '\t' + near + '\t' + outcome + '\t' + faultFree + '\t' + i + '\t' + options);
                if (faultFree.equals("passed")) return;
            }
            catch (Throwable t)
            {
                // (a mutation that cannot be applied, e.g. to a genome of the wrong shape)
            }
        }
        System.out.println("NEARBY\t" + config + '\t' + lineage + "\tnone\t-\t" + tries + '\t' + options);
    }

    public static void main(String[] args) throws IOException
    {
        String file = null;
        boolean asRecorded = false;
        int nearby = 0;
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                default: throw new IllegalArgumentException("Invalid option: " + args[i]);
                case "-file": file = args[i + 1]; break;
                case "-as-recorded": asRecorded = Boolean.parseBoolean(args[i + 1]); break;
                case "-nearby": nearby = Integer.parseInt(args[i + 1]); break;
            }
        }
        List<String> lines = Files.readAllLines(Paths.get(file));
        for (String line : lines)
        {
            if (line.isEmpty() || line.startsWith("#"))
                continue;
            String[] cols = line.split("\t");
            Matcher m = REPRODUCER.matcher(cols[cols.length - 1]);
            if (!m.find())
                continue;
            String config = m.group(1), recorded = m.group(2), lineage = m.group(3);
            String options = asRecorded ? ScenarioOptions.reproducerArgs(recorded) + ((recorded + ' ').contains("-max-run-seconds ") ? "" : " -max-run-seconds 30")
                                        : currentDefaults(recorded);
            KnownDetections.Detection detection = new KnownDetections.Detection(config, options, lineage, null);
            String outcome, faultFree;
            try
            {
                outcome = detection.run(new DirectedBurn.Result());
                faultFree = detection.runFaultFree(new DirectedBurn.Result());
            }
            catch (Throwable t)
            {
                outcome = "error:" + t.getClass().getSimpleName();
                faultFree = "-";
            }
            System.out.println("REPRO\t" + config + '\t' + lineage + '\t' + outcome + '\t' + faultFree + '\t' + options);
            if (nearby > 0 && (outcome.equals("passed") || !faultFree.equals("passed")))
                nearby(config, options, lineage, nearby);
        }
        System.exit(0);
    }
}
