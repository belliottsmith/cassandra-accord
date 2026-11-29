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
import javax.annotation.Nullable;

import org.agrona.collections.Long2LongHashMap;
import org.agrona.collections.LongHashSet;

import accord.utils.RandomSource;

/**
 * Localised graph search around interesting and rarely-visited abstract protocol states along trajectories.
 *
 * Rather than global BFS/DFS from the initial state (which scales poorly with branching factor) or purely end-of-run
 * feature novelty, {@link AbstractStates} computes a symmetry-reduced abstract protocol state hash and an
 * interest score at each decision step of a run. We maintain a global table of visited state hashes, and a frontier of
 * interesting, rarely-visited pivot states {@code (genome, call, stateHash, interest, depth)}.
 *
 * Search alternates between:
 *  - running trajectories from {@link GuidedSearch} (fresh genomes and structural mutations of the feature corpus),
 *    harvesting novel high-interest states along each trajectory as new pivots; and
 *  - performing bounded local BFS/DFS branches around a selected pivot (perturbing the decision at {@code call}, or a
 *    neighbouring step {@code call +/- 1}), extending the local search deeper (up to {@link #MAX_DEPTH}) only when the
 *    perturbation reaches an abstract state not already reached by commutative reorderings.
 */
public class GraphSearch implements Search
{
    static final int MAX_DEPTH = 3;
    static final int MAX_FRONTIER = 4_000;

    static class Pivot
    {
        final Genome genome;
        final long call;
        final long stateHash;
        final int interest;
        final int depth;
        int branches;

        Pivot(Genome genome, long call, long stateHash, int interest, int depth)
        {
            this.genome = genome;
            this.call = call;
            this.stateHash = stateHash;
            this.interest = interest;
            this.depth = depth;
        }
    }

    final RandomSource random;
    final GuidedSearch guided;
    /** number of runs that have visited each symmetry-reduced abstract state hash */
    final Long2LongHashMap visitedStates = new Long2LongHashMap(0);
    /** pivots (stateHash) already added at depth 0, so we do not flood the frontier with duplicates of the same state */
    final LongHashSet pivotStates = new LongHashSet();
    final List<Pivot> frontier = new ArrayList<>();
    float branchChance = 0.35f;
    @Nullable Pivot activePivot;
    long activeBranchCall = -1;

    GraphSearch(RandomSource random, GuidedSearch guided)
    {
        this.random = random;
        this.guided = guided;
    }

    @Override
    public Genome next()
    {
        activePivot = null;
        activeBranchCall = -1;
        if (frontier.isEmpty() || !random.decide(branchChance))
            return guided.next();

        Pivot pivot = selectPivot();
        ++pivot.branches;
        if (pivot.branches >= 6)
            frontier.remove(pivot);

        // branch at the pivot decision, or a neighbouring decision in its immediate local window
        long offset = pivot.branches == 1 ? 0 : random.nextInt(-1, 2);
        long targetCall = Math.max(0, pivot.call + offset);
        activePivot = pivot;
        activeBranchCall = targetCall;
        return pivot.genome.flip(targetCall, random.nextLong());
    }

    private Pivot selectPivot()
    {
        Pivot best = null;
        double bestScore = -1;
        int tournament = Math.min(6, frontier.size());
        for (int i = 0 ; i < tournament ; ++i)
        {
            Pivot candidate = frontier.get(random.nextInt(frontier.size()));
            long visits = Math.max(1, visitedStates.get(candidate.stateHash));
            double score = (1.0 + candidate.interest) / (visits * Math.sqrt(1 + candidate.branches) * (1 + 0.5 * candidate.depth));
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
        guided.record(genome, result);
        LongHashSet seenInRun = new LongHashSet();
        Pivot parent = activePivot;
        long branchCall = activeBranchCall;
        for (AbstractStates.Step step : result.stepStates)
        {
            long call = step.call;
            long stateHash = step.stateHash;
            int interest = step.interest;
            long priorVisits = visitedStates.get(stateHash);
            if (seenInRun.add(stateHash))
                visitedStates.put(stateHash, priorVisits + 1);

            if (call < result.startCalls)
                continue;

            // if this run branched from a parent pivot at branchCall, check whether the immediately resulting state
            // at branchCall + 1 is novel (i.e. did not merely commute to an already-visited state); if so, extend the
            // local search deeper from this new state
            if (parent != null && parent.depth < MAX_DEPTH && call == branchCall + 1 && priorVisits == 0)
                addPivot(new Pivot(genome, call, stateHash, Math.max(interest, parent.interest), parent.depth + 1));
            else if (interest >= 6 && priorVisits == 0 && pivotStates.add(stateHash))
                addPivot(new Pivot(genome, call, stateHash, interest, parent == null ? 0 : Math.min(MAX_DEPTH, parent.depth + 1)));
        }
    }

    private void addPivot(Pivot pivot)
    {
        if (frontier.size() >= MAX_FRONTIER)
            frontier.remove(random.nextInt(frontier.size()));
        frontier.add(pivot);
    }

    @Override
    public String describe()
    {
        return guided.describe() + "; states " + visitedStates.size() + ", frontier " + frontier.size();
    }
}
