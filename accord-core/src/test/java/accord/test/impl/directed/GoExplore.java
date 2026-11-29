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

import org.agrona.collections.Long2ObjectHashMap;

import accord.utils.RandomSource;

/**
 * Go-Explore over protocol states (Ecoffet et al., "First return, then explore", Nature 2021; cf. multilevel splitting
 * in rare-event simulation), for the schedule director. An archive keeps, for each {@link Cells cell} (a coarse
 * abstraction of the cluster's protocol state) ever reached, the first run that reached it and the call at which it
 * did. Each run either draws a fresh genome, or chooses a cell (favouring those chosen, and seen, least often, and
 * those whose last choices led somewhere new), returns to it exactly by replaying its run up to that call, and
 * explores from it by redrawing the rest of the run ({@link Genome#redraw}). Every cell a run reaches after its return
 * is counted, and new ones are added. So a run that reaches a rare partial state is resumed from that state, rather
 * than (as by generation or guided search) left to recur by chance: where a fault needs a conjunction of conditions
 * that build up over a run, the cost of reaching it falls from the product of their probabilities towards their sum.
 *
 * Cells are protocol states, never fault activations, so the search is as general as the abstraction.
 */
public class GoExplore implements Search
{
    static final class Cell
    {
        final long hash;
        final String lineage;
        final long call;
        int chosen, chosenSinceNew, seen;

        Cell(long hash, String lineage, long call)
        {
            this.hash = hash;
            this.lineage = lineage;
            this.call = call;
        }

        double score()
        {
            return 1 / Math.sqrt(1 + chosen) + 1 / Math.sqrt(1 + chosenSinceNew) + 1 / Math.sqrt(1 + seen);
        }
    }

    final RandomSource random;
    final ScenarioOptions options;
    final FeatureCounts features;
    final Long2ObjectHashMap<Cell> archive = new Long2ObjectHashMap<>();
    final List<Cell> cells = new ArrayList<>();
    /** the chance a run draws a fresh genome (for configurations' diversity), rather than returning to a cell */
    float freshChance = 0.1f;
    /** the number of cells a choice is a tournament between */
    int tournament = 8;
    /** the most cells kept (beyond it, a new cell replaces a random one) */
    int maxCells = 300_000;

    Cell active;
    long returns, fresh, added;

    GoExplore(RandomSource random, ScenarioOptions options, FeatureCounts features)
    {
        this.random = random;
        this.options = options;
        this.features = features;
    }

    @Override
    public Genome next()
    {
        active = null;
        if (cells.isEmpty() || random.decide(freshChance))
        {
            ++fresh;
            return Genome.random(random.nextLong(), options);
        }
        Cell cell = select();
        ++cell.chosen;
        ++cell.chosenSinceNew;
        active = cell;
        ++returns;
        return Genome.parse(cell.lineage, options).redraw(cell.call, random.nextLong());
    }

    private Cell select()
    {
        Cell best = null;
        double bestScore = -1;
        for (int i = 0 ; i < Math.min(tournament, cells.size()) ; ++i)
        {
            Cell candidate = cells.get(random.nextInt(cells.size()));
            double score = candidate.score();
            if (score > bestScore)
            {
                best = candidate;
                bestScore = score;
            }
        }
        return best;
    }

    @Override
    public void record(Genome genome, DirectedBurn.Result result)
    {
        features.record(result.features);
        Cells run = result.cells;
        if (run == null)
            return;
        // (the cells up to and including the return are the parent run's)
        long from = active == null ? Long.MIN_VALUE : active.call;
        int found = 0;
        for (int i = 0 ; i < run.calls.size() ; ++i)
        {
            long call = run.calls.getLong(i);
            if (call <= from)
                continue;
            long hash = run.cells.getLong(i);
            Cell cell = archive.get(hash);
            if (cell != null)
            {
                ++cell.seen;
                continue;
            }
            cell = new Cell(hash, genome.lineage, call);
            archive.put(hash, cell);
            if (cells.size() < maxCells)
            {
                cells.add(cell);
            }
            else
            {
                int replace = random.nextInt(cells.size());
                archive.remove(cells.get(replace).hash);
                cells.set(replace, cell);
            }
            ++found;
            ++added;
        }
        if (active != null && found > 0)
            active.chosenSinceNew = 0;
    }

    @Override
    public String describe()
    {
        return "; cells " + cells.size() + " (added " + added + "), returns " + returns + ", fresh " + fresh;
    }
}
