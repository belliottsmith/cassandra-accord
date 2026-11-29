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

import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.impl.progresslog.TxnStateKind;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.RUN;
import static accord.test.impl.directed.Choice.Verb.TIMEOUT;

/**
 * A director that delivers every message in a random order, never drops or fails anything, and does not
 * otherwise intervene unless the simulation appears to be stalled with work incomplete. In this case it
 * {@link #unstall}s by picking uniformly between the available categories of: timing out awaited replies;
 * running progress log entries for waiting transactions; running progress log entries for home shards
 * (i.e. recovery); and firing local timeouts. We pick fairly between categories as a waiting transaction may
 * poll indefinitely without progress until some other category of action is taken.
 *
 * This is used directly for uninteresting phases of a simulation (such as startup), and as a fallback for
 * more deliberate directors.
 */
public class BenignDirector implements DirectedSimulation.Director
{
    final RandomSource random;

    public BenignDirector(RandomSource random)
    {
        this.random = random;
    }

    @Override
    public @Nullable Decision decide(DirectedSimulation simulation, Choices choices)
    {
        if (!choices.messages.isEmpty())
            return Decision.of(random.pick(choices.messages), DELIVER, "benign");

        if (choices.canAdvance)
            return Decision.ADVANCE;

        if (simulation.isWorkComplete())
            return null;

        return unstall(choices, ignore -> true, false);
    }

    /**
     * Pick some action that may allow a stalled simulation to make progress
     * @param fairTimeouts pick the awaited reply to time out fairly between kinds of callback (see {@link #pickTimeout});
     *                     otherwise uniformly
     */
    public @Nullable Decision unstall(Choices choices, Predicate<Choice> permit, boolean fairTimeouts)
    {
        return Reservoir.sampleNonNull(random,
            fairTimeouts ? pickTimeout(choices.awaitingReplies, permit) : pick(choices.awaitingReplies, permit, TIMEOUT),
            pick(choices.progressLog, c -> c.runKind == TxnStateKind.Waiting && permit.test(c), RUN),
            pick(choices.progressLog, c -> c.runKind == TxnStateKind.Home && permit.test(c), RUN),
            pick(choices.timeouts, permit, FIRE)
        );
    }

    /**
     * With {@code fairTimeouts}, time out an awaited reply picking fairly between the kinds of callback awaiting them: otherwise a kind of
     * request re-sent indefinitely (e.g. a Waiting progress log's Await polls, thousands of which may be in flight)
     * starves the timeouts of the others (e.g. a recovery's dropped BeginRecovery replies, on which the recovery
     * and so the simulation then waits forever), which real time would fire first
     */
    private @Nullable Decision pickTimeout(List<DirectedNetwork.AwaitingReply> choices, Predicate<Choice> permit)
    {
        DirectedNetwork.AwaitingReply pick = Reservoir.sampleStratified(random, choices, permit, awaiting -> awaiting.callback().getClass());
        return pick == null ? null : Decision.of(pick, TIMEOUT, "unstall");
    }

    private <C extends Choice> @Nullable Decision pick(List<C> choices, Predicate<? super C> permit, Choice.Verb verb)
    {
        C pick = Reservoir.sample(random, choices, permit);
        return pick == null ? null : Decision.of(pick, verb, "unstall");
    }
}
