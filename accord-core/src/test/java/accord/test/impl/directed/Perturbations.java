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
import java.util.function.Predicate;
import javax.annotation.Nullable;

import accord.impl.progresslog.TxnStateKind;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.utils.RandomSource;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.DROP;
import static accord.test.impl.directed.Choice.Verb.FAIL;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.RUN;
import static accord.test.impl.directed.Choice.Verb.SLOW;
import static accord.test.impl.directed.Choice.Verb.TIMEOUT;
import static accord.test.impl.directed.DirectedNetwork.isClientPoll;

/**
 * Pick alternatives to a director's decision, for exploring executions that diverge from a common prefix.
 * Alternatives are grouped into categories, and we pick a category uniformly from those available other than the
 * category of the original decision (though delivering a different message is always permitted), so that rarer
 * categories of decision (e.g. timeouts, or recoveries) are explored as readily as common ones (e.g. deliveries).
 */
public class Perturbations
{
    public enum Category
    {
        /** deliver a message other than the one originally chosen (i.e. reorder) */
        DELIVER_OTHER,
        /** drop the message originally chosen for delivery, if any, or else some other message */
        DROP,
        /** fail a message (i.e. report a failure to the sender's callback) */
        FAIL,
        TIMEOUT_REPLY,
        SLOW_REPLY,
        RUN_HOME,
        RUN_WAITING,
        FIRE_TIMEOUT
    }

    public static @Nullable Category categoryOf(@Nullable Decision decision)
    {
        if (decision == null || decision.choice == null)
            return null;

        switch (decision.verb)
        {
            default: return null;
            case DELIVER: return Category.DELIVER_OTHER;
            case DROP: return Category.DROP;
            case FAIL: return Category.FAIL;
            case TIMEOUT: return Category.TIMEOUT_REPLY;
            case SLOW: return Category.SLOW_REPLY;
            case FIRE: return Category.FIRE_TIMEOUT;
            case RUN:
                // (a recovery the director starts itself, see DirectedSimulation.StartChoice, is a Home run's equivalent)
                if (!(decision.choice instanceof DirectedSimulation.ProgressLogChoice)) return Category.RUN_HOME;
                return ((DirectedSimulation.ProgressLogChoice) decision.choice).runKind == TxnStateKind.Home ? Category.RUN_HOME : Category.RUN_WAITING;
        }
    }

    /**
     * @return an alternative decision of a different category, or null if there is none
     */
    public static @Nullable Decision alternative(RandomSource random, @Nullable Decision original, Choices choices)
    {
        Category originalCategory = categoryOf(original);
        Choice originalChoice = original == null ? null : original.choice;
        // prefer non-destructive reorderings (delivering another message, or running a progress log entry),
        // as dropping or failing recovery/commit messages frequently strands the transaction
        if (random.decide(0.85f))
        {
            Decision reorder = pick(random, choices.messages, c -> c != originalChoice && !c.isFromClient() && !isClientPoll(c.awaiting()), DELIVER, "perturb:" + Category.DELIVER_OTHER);
            if (reorder != null)
                return reorder;
        }
        List<Decision> options = new ArrayList<>();
        for (Category category : new Category[] { Category.DELIVER_OTHER, Category.RUN_HOME, Category.RUN_WAITING, Category.SLOW_REPLY })
        {
            if (category == originalCategory && category != Category.DELIVER_OTHER)
                continue;

            Decision option = pick(random, category, originalChoice, choices);
            if (option != null)
                options.add(option);
        }
        return options.isEmpty() ? null : random.pick(options);
    }

    private static @Nullable Decision pick(RandomSource random, Category category, @Nullable Choice original, Choices choices)
    {
        String reason = "perturb:" + category;
        switch (category)
        {
            default: throw new AssertionError();
            case DELIVER_OTHER: return pick(random, choices.messages, c -> c != original && !isClientPoll(c.awaiting()), DELIVER, reason);
            case DROP:
                if (original instanceof DirectedNetwork.InFlight && original.permits(DROP) && !isClientPoll(((DirectedNetwork.InFlight) original).awaiting()))
                    return Decision.of(original, DROP, reason);
                return pick(random, choices.messages, c -> c.permits(DROP) && !isClientPoll(c.awaiting()), DROP, reason);
            case FAIL: return pick(random, choices.messages, c -> c.permits(FAIL) && !isClientPoll(c.awaiting()), FAIL, reason);
            case TIMEOUT_REPLY: return pick(random, choices.awaitingReplies, c -> !c.isClientPoll(), TIMEOUT, reason);
            case SLOW_REPLY: return pick(random, choices.awaitingReplies, c -> c.permits(SLOW) && !c.isClientPoll(), SLOW, reason);
            case RUN_HOME: return pick(random, choices.progressLog, c -> c.runKind == TxnStateKind.Home, RUN, reason);
            case RUN_WAITING: return pick(random, choices.progressLog, c -> c.runKind == TxnStateKind.Waiting, RUN, reason);
            case FIRE_TIMEOUT: return pick(random, choices.timeouts, c -> true, FIRE, reason);
        }
    }

    private static <C extends Choice> @Nullable Decision pick(RandomSource random, List<C> choices, Predicate<? super C> filter, Choice.Verb verb, String reason)
    {
        C pick = Reservoir.sample(random, choices, filter);
        return pick == null ? null : Decision.of(pick, verb, reason);
    }
}
