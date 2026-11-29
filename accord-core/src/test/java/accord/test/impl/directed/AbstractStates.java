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
import java.util.function.Function;
import javax.annotation.Nullable;

import accord.local.Command;
import accord.local.Node;
import accord.primitives.SaveStatus;
import accord.primitives.TxnId;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.ProtocolModel.Phase;
import accord.utils.RandomSource;

/**
 * Records a coarse, symmetry-reduced abstract protocol state hash and an interest score at each decision step of a
 * run, for localised graph search (see {@link GraphSearch}).
 *
 * The state of each transaction is summarised by the number of replicas (capped at 3) at each protocol status
 * (e.g. PreAccepted with a fast or slow vote, Accepted, Stable), so that states differing only in which replicas are
 * in each status are equivalent; together with the status of each plan and the kinds of message in flight.
 * Interest favours states that stress recovery, e.g. a transaction Stable on exactly one replica while others have
 * yet to commit it.
 */
class AbstractStates
{
    static class Step
    {
        final long call;
        final long stateHash;
        final int interest;

        Step(long call, long stateHash, int interest)
        {
            this.call = call;
            this.stateHash = stateHash;
            this.interest = interest;
        }
    }

    static final int MAX_INTEREST_FROM_MESSAGES = 12;

    final List<Plan> plans;
    final ProtocolModel model;
    final Iterable<Node> nodes;
    final Function<InFlight, Plan> planFor;
    final List<Step> steps = new ArrayList<>();

    AbstractStates(List<Plan> plans, ProtocolModel model, Iterable<Node> nodes, Function<InFlight, Plan> planFor)
    {
        this.plans = plans;
        this.model = model;
        this.nodes = nodes;
        this.planFor = planFor;
    }

    void record(long call, Choices choices)
    {
        long h = 0xcbf29ce484222325L;
        int interest = 0;
        int activePlans = 0;
        for (Plan plan : plans)
        {
            h = (h ^ plan.status.ordinal()) * 0x100000001b3L;
            if (plan.status != Plan.Status.PENDING && plan.status != Plan.Status.COMPLETE)
                ++activePlans;
            if (plan.hasStopped() && !plan.recoveringFrom.isEmpty())
                interest += 2;
            if (plan.txnId == null)
                continue;

            TxnId txnId = plan.txnId;
            int preFast = 0, preSlow = 0, accepted = 0, committed = 0, stable = 0, applied = 0, invalidated = 0, withDeps = 0;
            for (Node node : nodes)
            {
                Command command = LocalCommands.find(node, txnId, c -> c.saveStatus() != SaveStatus.Uninitialised);
                if (command == null)
                    continue;

                switch (command.status())
                {
                    default: break;
                    case PreAccepted:
                        if (txnId.equals(command.executeAt())) ++preFast;
                        else ++preSlow;
                        break;
                    case AcceptedMedium:
                    case AcceptedSlow:
                        ++accepted;
                        break;
                    case PreCommitted:
                    case Committed:
                        ++committed;
                        break;
                    case Stable:
                        ++stable;
                        break;
                    case PreApplied:
                    case Applied:
                        ++applied;
                        break;
                    case Invalidated:
                        ++invalidated;
                        break;
                }
                if (command.partialDeps() != null && command.partialDeps().txnIdCount() > 0)
                    ++withDeps;
            }

            int stableOrApplied = stable + applied;
            int uncommitted = preFast + preSlow + accepted;
            if (stableOrApplied == 1 && uncommitted >= 1)
                interest += 5;
            else if (stableOrApplied == 0 && uncommitted >= 1 && plan.hasStopped())
                interest += 3;

            long summary = (cap(preFast) << 18) | (cap(preSlow) << 15) | (cap(accepted) << 12)
                           | (cap(committed) << 9) | (cap(stable) << 6) | (cap(applied) << 3)
                           | cap(invalidated) | (cap(withDeps) << 21);
            h = (h ^ summary) * 0x100000001b3L;
        }
        if (activePlans >= 2)
            interest += 2;

        long messageKinds = 0;
        for (InFlight message : choices.messages)
        {
            if (message.isFromClient())
                continue;

            Phase phase = phaseOf(message);
            if (phase == Phase.OTHER)
                continue;

            Plan plan = planFor.apply(message);
            int bit = ((plan == null ? 0 : (plan.op & 1)) * 20) + (phase.ordinal() * 2) + (message.isReply() ? 1 : 0);
            messageKinds |= 1L << (bit & 63);
            if (!message.isReply() && (phase == Phase.BEGIN_RECOVERY || phase == Phase.ACCEPT || phase == Phase.COMMIT))
                interest = Math.min(interest + 1, MAX_INTEREST_FROM_MESSAGES);
        }
        steps.add(new Step(call, RandomSource.mixSeed(h ^ messageKinds), interest));
    }

    private static long cap(int count)
    {
        return Math.min(count, 3);
    }

    /**
     * @return the phase of a request, or of the request a reply responds to
     */
    private Phase phaseOf(InFlight message)
    {
        if (!message.isReply())
            return Phase.of(message.message());
        @Nullable ProtocolModel.PhaseState state = model.stateOf(message);
        return state == null ? Phase.OTHER : state.phase;
    }
}
