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

import accord.utils.RandomSource;

/**
 * Relaxations of a (minimised) schedule, redrawing one aspect of it as the generator would draw it, so that the
 * fraction of relaxed schedules still detecting a fault estimates the probability that the generator draws that
 * aspect suitably, given the rest (plans/archive/REFACTOR_PLAN.md, stage 2). Only the interleaving model's aspects
 * remain: the positions model's relaxations (order, recipients, selectors, relations, windows, start roles) went with
 * it (track-A-nopos).
 */
public final class Relaxation
{
    private Relaxation() {}

    /**
     * Redraw one aspect of the interleaving model's genes as the generator would
     * (a fresh keyed draw, from a new seed): the explicit rounds' cuts (level and seed), order seeds, modes (and their
     * level overrides), or reply levels; the anchors; the suspect features; or all of them (a new seed, no explicit
     * lines).
     */
    public static Schedule levels(Schedule schedule, RandomSource random, String aspect)
    {
        Schedule s = schedule.copy();
        Schedule fresh = schedule.copy();
        fresh.levelsSeed = random.nextLong() | 1;
        fresh.roundGenes.clear();
        fresh.anchorGenes.clear();
        fresh.suspectGenes.clear();
        fresh.crashReplyGenes.clear();
        switch (aspect)
        {
            case "all":
                return fresh;
            case "anchors":
                for (Schedule.FlowGenes flow : s.flows)
                    if (flow.type != Schedule.FlowType.COORD || flow.op > 0) s.anchorGenes.put(flow.label(), RoundEngine.anchor(fresh, flow).spec());
                return s;
            case "suspect":
                s.suspectGenes.clear();
                for (Schedule.FlowGenes flow : s.flows)
                    if (flow.type == Schedule.FlowType.REC) s.suspectGenes.put(flow.label(), random.decide(s.suspectChance) ? "on" : "off");
                return s;
        }
        for (java.util.Map.Entry<String, Schedule.RoundGenes> e : s.roundGenes.entrySet())
        {
            Schedule.RoundGenes genes = e.getValue(), drawn = fresh.drawnRoundGenes(e.getKey(), Mutations.kindOfKey(e.getKey()));
            switch (aspect)
            {
                case "cuts": genes.cut = drawn.cut; genes.fraction = drawn.fraction; genes.cutSeed = drawn.cutSeed; genes.shards = null; break;
                case "order": genes.ordSeed = drawn.ordSeed; break;
                case "modes": genes.mode = drawn.mode; genes.modeSeed = drawn.modeSeed; genes.cu = null; break;
                case "replies": genes.reply = drawn.reply; break;
                default: throw new IllegalArgumentException(aspect);
            }
        }
        return s;
    }
}
