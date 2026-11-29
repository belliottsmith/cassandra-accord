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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.ToIntFunction;

import accord.test.impl.directed.schedule.Schedule.Fate;
import accord.test.impl.directed.schedule.Schedule.FlowGenes;
import accord.test.impl.directed.schedule.Schedule.Slot;

/**
 * Greedy minimisation of an extracted schedule towards the generator's vocabulary (plans/archive/REFACTOR_PLAN.md, stage 2): each
 * step removes one feature the generator cannot draw (an auxiliary message's position, a reply's position apart from
 * its request's, an explicit timeout, a fate other than delivery, a position of its own for some of a round's
 * recipients, a start node, a node fault, a local timeout), keeping it only if the schedule then stops detecting the
 * fault. What remains is what detection needs: a list of the vocabulary the generator lacks, or must compose rarely.
 *
 * Steps are tried in groups first (e.g. every auxiliary message of a flow), then singly, until none applies.
 */
public final class Minimisation
{
    private Minimisation() {}

    /** a simplification of a schedule */
    static final class Step
    {
        final String description;
        final Consumer<Schedule> apply;

        Step(String description, Consumer<Schedule> apply)
        {
            this.description = description;
            this.apply = apply;
        }
    }

    /**
     * @param detections the number of runs (of some fixed number) in which the schedule detects the fault
     * @param threshold the number of detections a simplified schedule must keep
     * @param log receives each step taken
     * @return the minimised schedule
     */
    public static Schedule minimise(Schedule schedule, ToIntFunction<Schedule> detections, int threshold, Consumer<String> log)
    {
        schedule = schedule.copy();
        boolean changed = true;
        while (changed)
        {
            changed = false;
            for (boolean groups : new boolean[] { true, false })
            {
                int i = 0;
                while (true)
                {
                    List<Step> steps = steps(schedule, groups);
                    if (i >= steps.size())
                        break;
                    Step step = steps.get(i);
                    Schedule candidate = schedule.copy();
                    step.apply.accept(candidate);
                    if (candidate.toText().equals(schedule.toText())) { ++i; continue; }
                    int detected = detections.applyAsInt(candidate);
                    if (detected >= threshold)
                    {
                        log.accept("  - " + step.description + " (" + detected + ')');
                        schedule = candidate;
                        changed = true;
                        // (the steps are enumerated afresh; the one at this index is now another)
                    }
                    else
                    {
                        ++i;
                    }
                }
            }
        }
        return schedule;
    }

    private static List<Step> steps(Schedule schedule, boolean groups)
    {
        List<Step> steps = new ArrayList<>();
        for (int f = 0 ; f < schedule.flows.size() ; ++f)
        {
            int fi = f;
            FlowGenes flow = schedule.flows.get(f);
            String label = flow.label();
            if (groups)
                continue;
            if (flow.node >= 0)
                steps.add(new Step(label + ": any start node", s -> s.flows.get(fi).node = -1));
            if (flow.localTimeouts != null)
            {
                for (int j = 0 ; j < flow.localTimeouts.size() ; ++j)
                {
                    int ji = j;
                    steps.add(new Step(label + ": no local timeout " + flow.localTimeouts.get(j), s -> s.flows.get(fi).localTimeouts.remove(ji)));
                }
            }
        }
        // the interleaving model's explicit lines (step 8): each back to its keyed draw, the generator's own vocabulary
        if (groups)
        {
            if (!schedule.roundGenes.isEmpty()) steps.add(new Step("every round by draw", s -> s.roundGenes.clear()));
            if (!schedule.anchorGenes.isEmpty()) steps.add(new Step("every anchor by draw", s -> s.anchorGenes.clear()));
            if (!schedule.suspectGenes.isEmpty()) steps.add(new Step("every suspect feature by draw", s -> s.suspectGenes.clear()));
            if (!schedule.crashReplyGenes.isEmpty()) steps.add(new Step("every crash reply level by draw", s -> s.crashReplyGenes.clear()));
            boolean cu = false;
            for (Schedule.RoundGenes genes : schedule.roundGenes.values()) cu |= genes.cu != null;
            if (cu) steps.add(new Step("no level overrides", s -> { for (Schedule.RoundGenes genes : s.roundGenes.values()) genes.cu = null; }));
        }
        else
        {
            for (java.util.Map.Entry<String, Schedule.RoundGenes> e : schedule.roundGenes.entrySet())
            {
                String key = e.getKey();
                steps.add(new Step("round " + key + " by draw", s -> s.roundGenes.remove(key)));
                if (e.getValue().cu != null)
                    for (String cu : e.getValue().cu.keySet())
                        steps.add(new Step("round " + key + ": cu " + cu + " by draw", s -> { Schedule.RoundGenes genes = s.roundGenes.get(key); if (genes != null && genes.cu != null) genes.cu.remove(cu); }));
            }
            for (String label : schedule.anchorGenes.keySet())
                steps.add(new Step("anchor " + label + " by draw", s -> s.anchorGenes.remove(label)));
            for (String label : schedule.suspectGenes.keySet())
                steps.add(new Step("suspect " + label + " by draw", s -> s.suspectGenes.remove(label)));
            for (String label : schedule.crashReplyGenes.keySet())
                steps.add(new Step("crash reply " + label + " by draw", s -> s.crashReplyGenes.remove(label)));
        }
        if (!groups)
        {
            for (int j = 0 ; j < schedule.faults.size() ; ++j)
            {
                int ji = j;
                steps.add(new Step("no fault " + schedule.faults.get(j).toString(), s -> s.faults.remove(ji)));
            }
        }
        return steps;
    }

    /**
     * @return what of the schedule the generator cannot draw: per kind of feature, how many remain
     */
    public static Map<String, Integer> residue(Schedule schedule)
    {
        Map<String, Integer> residue = new TreeMap<>();
        for (FlowGenes flow : schedule.flows)
        {
            if (flow.node >= 0) residue.merge("start node", 1, Integer::sum);
            if (flow.localTimeouts != null) residue.merge("local timeouts", flow.localTimeouts.size(), Integer::sum);
        }
        if (!schedule.faults.isEmpty()) residue.merge("node faults", schedule.faults.size(), Integer::sum);
        if (!schedule.roundGenes.isEmpty()) residue.merge("explicit rounds", schedule.roundGenes.size(), Integer::sum);
        for (Schedule.RoundGenes genes : schedule.roundGenes.values())
            if (genes.cu != null) residue.merge("level overrides", genes.cu.size(), Integer::sum);
        if (!schedule.anchorGenes.isEmpty()) residue.merge("explicit anchors", schedule.anchorGenes.size(), Integer::sum);
        if (!schedule.suspectGenes.isEmpty()) residue.merge("explicit suspect features", schedule.suspectGenes.size(), Integer::sum);
        if (!schedule.crashReplyGenes.isEmpty()) residue.merge("explicit crash reply levels", schedule.crashReplyGenes.size(), Integer::sum);
        return residue;
    }
}
