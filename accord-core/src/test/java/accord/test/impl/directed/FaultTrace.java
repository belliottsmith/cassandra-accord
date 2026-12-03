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
import java.util.Map;

import accord.api.ProtocolModifiers.Faults;
import accord.burn.BurnTestBase;

/**
 * (Track BC, achievability funnels; measurement only, changes nothing in generated runs) A compact trace of one
 * reproducer, for reading a fault's harm route: every message event (decision, verb, src -> dst, the message), each
 * fault activation, and the run's features (branch events by transaction label) with the decision they were first
 * seen at; then the same genome without the faults (attribution). Works for either director.
 * <pre>
 * FaultTrace DirectedBurn -config X [options] -genome L [-width 220] [-replies true] [-schedule-file F]
 * </pre>
 */
public final class FaultTrace
{
    static
    {
        BurnTestBase.configure();
    }

    public static void main(String[] args)
    {
        String config = "control", genomeLine = null, scheduleFile = null;
        int width = 220;
        boolean replies = true;
        StringBuilder optionArgs = new StringBuilder();
        for (int i = args.length > 0 && args[0].equals("DirectedBurn") ? 1 : 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": config = args[i + 1]; break;
                case "-genome": genomeLine = args[i + 1]; break;
                case "-width": width = Integer.parseInt(args[i + 1]); break;
                case "-replies": replies = Boolean.parseBoolean(args[i + 1]); break;
                case "-schedule-file": scheduleFile = args[i + 1]; break;
                default: optionArgs.append(' ').append(args[i]).append(' ').append(args[i + 1]);
            }
        }
        FaultBench.Config cfg = FaultBench.config(config);
        cfg.apply();
        String all = ((cfg.options == null ? "" : cfg.options + ' ') + optionArgs).trim();
        ScenarioOptions options = ScenarioOptions.fromArgs(all);
        Genome genome = Genome.parse(genomeLine, options);

        List<String> lines = new ArrayList<>();
        DirectedBurn.Result r = new DirectedBurn.Result();
        r.hashDecisions = false;
        if (scheduleFile != null)
        {
            try { r.schedule = accord.test.impl.directed.schedule.Schedule.parse(new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(scheduleFile)))); }
            catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
        }
        final int w = width;
        final boolean withReplies = replies;
        r.onAttach = (simulation, result) -> {
            java.util.function.Consumer<Faults.Fault> prior = Faults.onActivated;
            Faults.onActivated = f -> {
                lines.add(String.format("%5d ACTIVATED %s", simulation.calls(), f));
                if (prior != null) prior.accept(f);
            };
            simulation.network().addListener(new DirectedNetwork.Listener()
            {
                void line(String verb, DirectedNetwork.InFlight m)
                {
                    if (!withReplies && m.isReply()) return;
                    String text = String.valueOf(m.message());
                    if (text.length() > w) text = text.substring(0, w) + "...";
                    lines.add(String.format("%5d %-4s %s->%s #%d %s", simulation.calls(), verb, m.src(), m.dst(), m.messageId, text));
                }
                @Override public void onSend(DirectedNetwork.InFlight m) { line("SEND", m); }
                @Override public void onDeliver(DirectedNetwork.InFlight m) { line("DLVR", m); }
                @Override public void onDrop(DirectedNetwork.InFlight m) { line("DROP", m); }
                @Override public void onFail(DirectedNetwork.InFlight m) { line("FAIL", m); }
            });
        };
        long before = FaultBench.activations(cfg.faults);
        String outcome;
        String failure = null;
        try
        {
            DirectedBurn.run(genome, r);
            outcome = "passed";
        }
        catch (accord.burn.SimulationException e)
        {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            outcome = FaultBench.isBudgetExceeded(cause) ? "limit" : FaultBench.classify(cause);
            failure = cause.getClass().getSimpleName() + ": " + cause.getMessage();
            if (failure.length() > 600) failure = failure.substring(0, 600) + "...";
        }
        for (String line : lines) System.out.println(line);
        System.out.println("FEATURES (first decision)");
        List<Map.Entry<String, Long>> features = new ArrayList<>(r.features.entrySet());
        features.sort(Map.Entry.comparingByValue());
        for (Map.Entry<String, Long> e : features)
            System.out.printf("  %5d %s%n", e.getValue(), e.getKey());
        System.out.println("OUTCOME " + outcome + (failure == null ? "" : " " + failure));
        String why = FaultBench.unattributed(cfg, genome, before);
        System.out.println("ATTRIBUTED " + (why == null ? "yes" : "no (" + why + ")"));
    }
}
