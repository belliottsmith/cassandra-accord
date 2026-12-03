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

import accord.burn.BurnTestBase;

/**
 * (Track BC; a tool) Prints the schedule text a genome's schedule director runs (as {@code DirectedBurn
 * -schedule-file} reads it), for editing by hand: {@code ScheduleDump -config X [options] -genome L}.
 */
public final class ScheduleDump
{
    static
    {
        BurnTestBase.configure();
    }

    public static void main(String[] args)
    {
        String config = "control", genomeLine = null;
        StringBuilder optionArgs = new StringBuilder();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-genome": genomeLine = args[i + 1]; break;
                default: optionArgs.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        ScenarioOptions options = ScenarioOptions.fromArgs((optionArgs + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule").trim());
        Genome genome = Genome.parse(genomeLine, options);
        System.out.print(genome.schedule().toText());
    }
}
