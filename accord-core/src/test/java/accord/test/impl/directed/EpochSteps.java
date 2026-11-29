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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.EpochChanges.Held;
import accord.test.impl.directed.EpochChanges.Role;

/**
 * The steps of each of a run's epoch changes ({@link TopologySteps}, one per change: the first, and any
 * {@link EpochChanges.Genes#second}), each ordered and shaped by its own genes. Their messages interleave freely
 * unless ordered; an order of a later change may concern the roles of an earlier one (e.g. hold the second change's
 * {@code LEARN} at the first change's joining replica).
 */
class EpochSteps
{
    final ScenarioState scenario;
    final List<TopologySteps> changes = new ArrayList<>();
    /** whether the change of each index has been attempted (applied or rejected) */
    private IntPredicate attempted = ignore -> false;

    EpochSteps(ScenarioState scenario)
    {
        this.scenario = scenario;
        for (EpochChanges.Genes genes = scenario.genome.epochChange ; genes != null ; genes = genes.second)
            changes.add(new TopologySteps(scenario, this, genes));
    }

    void init(IntPredicate attempted)
    {
        this.attempted = attempted;
    }

    boolean isAttempted(int index)
    {
        return attempted.test(index);
    }

    void onChange(int index, EpochChanges.Change change)
    {
        changes.get(index).onChange(change);
    }

    void update(@Nullable Map<String, Long> events, long now)
    {
        for (TopologySteps steps : changes)
            steps.update(events, now);
    }

    void onDeliver(InFlight message, Map<String, Long> events, long now)
    {
        for (TopologySteps steps : changes)
            steps.onDeliver(message, events, now);
    }

    boolean holds(InFlight message)
    {
        for (TopologySteps steps : changes)
        {
            if (steps.holds(message))
                return true;
        }
        return false;
    }

    boolean holds(Plan plan, Held held)
    {
        for (TopologySteps steps : changes)
        {
            if (steps.holds(plan, held))
                return true;
        }
        return false;
    }

    boolean isAwaitingStep()
    {
        return isAwaitingStep(false);
    }

    boolean isAwaitingStep(boolean applied)
    {
        for (TopologySteps steps : changes)
        {
            if (steps.isAwaitingStep(applied))
                return true;
        }
        return false;
    }

    /**
     * @return the nodes of a role: a plan's coordinator, or a role of the change of the given index
     */
    Set<Id> nodes(Role role, int change, int op)
    {
        if (role == Role.COORDINATOR)
        {
            Plan plan = scenario.plans.get(op);
            return plan.coordinatorNode == null ? Collections.emptySet() : Collections.singleton(plan.coordinatorNode);
        }
        return change < changes.size() ? changes.get(change).roleNodes(role) : Collections.emptySet();
    }

    /**
     * @return true if every change of the run has been attempted, and the node has learned the latest epoch
     */
    boolean hasLearnedLatest(Id node)
    {
        for (int i = 0 ; i < changes.size() ; ++i)
        {
            if (!isAttempted(i))
                return false;
        }
        return scenario.simulation.nodes().get(node).topology().epoch() >= scenario.simulation.topologies.current().epoch();
    }

    @Override
    public String toString()
    {
        return changes.size() == 1 ? changes.get(0).toString()
                                   : changes.stream().map(TopologySteps::toString).collect(Collectors.joining(" / "));
    }
}
