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
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import accord.utils.RandomSource;

/**
 * Diagnosis helpers for the achievability analysis (plans/tracks/U-achievability.md): converting extracted schedules
 * (written for the stage-2 mechanics: genes bound by kind, recoveries started from the progress log) to today's
 * mechanics, and redrawing structural gene families of a schedule as today's generator ({@link Schedule#random}) would.
 * Draws nothing in generated runs: it is used only by {@code accord.test.impl.directed.Achievability}.
 */
public final class Families
{
    private Families() {}

    /**
     * today's mechanics (see {@link Schedule.Options}: binding, starts, crashEndsCoordination, fetchGate, unplanned), each
     * separately applicable; ORDER, DIRECT and GATE are always on since R-simplify.md P8 retired their alternatives (so
     * they change nothing here)
     */
    public enum Mechanic
    {
        /** genes bound to rounds in the order they occur: each flow's slots with parts compacted to the front, in order */
        ORDER,
        /** recoveries started by the director directly (direct starts), each via its {@link Schedule.FlowGenes#via} */
        DIRECT,
        /** a crashed coordinator's coordinations end */
        CRASH_ENDS,
        /** Waiting fetches gated until dissemination */
        GATE,
        /** unplanned flows get genes as they appear (a seed of their own) */
        UNPLANNED
    }

    public static final Set<Mechanic> ALL = EnumSet.allOf(Mechanic.class);

    /** @return the schedule under the given mechanics (a copy); {@code seed} gives the unplanned seed */
    public static Schedule withMechanics(Schedule schedule, Set<Mechanic> mechanics, long seed)
    {
        Schedule s = schedule.copy();
        if (mechanics.contains(Mechanic.CRASH_ENDS)) s.crashEndsCoordination = true;
        if (mechanics.contains(Mechanic.UNPLANNED) && s.unplannedSeed == 0) s.unplannedSeed = new accord.utils.DefaultRandom(seed).nextLong() | 1;
        return s;
    }

    public static Schedule.FlowGenes flow(int op, Schedule.FlowType type, int index)
    {
        return Schedule.flow(op, type, index);
    }

    public static accord.topology.Shard shard(ScheduleDirector director)
    {
        return director.context.keyShards().get(0);
    }

    public static accord.primitives.TxnId txnId(ScheduleDirector director, int op)
    {
        return director.context.txnId(op);
    }

    /** set every recovery's entry point (explicitly: {@link Schedule.FlowGenes#entryPoint}) */
    public static Schedule via(Schedule schedule, Schedule.Entry entry)
    {
        Schedule s = schedule.copy();
        for (Schedule.FlowGenes flow : s.flows)
            if (flow.type == Schedule.FlowType.REC)
                flow.entryPoint = entry;
        return s;
    }

    /** draw every recovery's entry point as the generator does (its quantile, {@link Schedule.FlowGenes#entryDraw}) */
    public static Schedule viaAsGenerator(Schedule schedule, RandomSource random, Schedule.Options options)
    {
        Schedule s = schedule.copy();
        for (Schedule.FlowGenes flow : s.flows)
        {
            if (flow.type != Schedule.FlowType.REC) continue;
            flow.entryPoint = null;
            flow.entryDraw = random.nextFloat();
        }
        return s;
    }

    /**
     * redraw each node fault's target as the generator does ({@link Schedule#fault}: relative to the run's flows, or
     * any node), keeping its position and heal
     */
    public static Schedule faultsAsGenerator(Schedule schedule, RandomSource random, Schedule.Options options)
    {
        Schedule s = schedule.copy();
        int txnCount = 0;
        for (Schedule.FlowGenes flow : s.flows) txnCount = Math.max(txnCount, flow.op + 1);
        for (int i = 0 ; i < s.faults.size() ; ++i)
        {
            Schedule.FaultGenes old = s.faults.get(i);
            Schedule.FaultGenes drawn = Schedule.fault(random, options, txnCount);
            drawn.heal = old.heal;
            s.faults.set(i, drawn);
        }
        return s;
    }
}
