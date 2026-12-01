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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import accord.impl.progresslog.TxnStateKind;
import accord.local.Node.Id;
import accord.test.impl.directed.Choice;
import accord.test.impl.directed.DirectedNetwork.AwaitingReply;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Choices;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.DirectedSimulation.ProgressLogChoice;
import accord.test.impl.directed.DirectedTimeouts;

import static accord.test.impl.directed.Choice.Verb.DELIVER;
import static accord.test.impl.directed.Choice.Verb.FIRE;
import static accord.test.impl.directed.Choice.Verb.TIMEOUT;

/**
 * The schedule director's liveness tail (R-simplify.md P10), once nothing the engine schedules can proceed:
 * unscheduled messages, clients told or lost, the clock, timeouts of crashed or lost requests, the benign director's
 * liveness actions and throttled releases (with the fetch gate, see {@link Schedule.FetchPhase}), and last local
 * timeouts. Its picks among candidates are keyed ({@link Schedule#tailSeed}, {@link #keyedPick}), not drawn from the
 * director's stream, so that a change elsewhere in a run does not reshuffle every later tail decision (R-simplify.md P2).
 */
final class Tail
{
    private final ScheduleDirector d;
    /** the number of keyed picks and coins so far (see {@link #keyedPick}) */
    private long picks;

    Tail(ScheduleDirector d)
    {
        this.d = d;
    }

    /** how far a transaction's decision has spread (see {@link #fetchLevel}) */
    enum FetchLevel { NONE, DECIDED, DISSEMINATED }

    /**
     * How far transaction {@code txn}'s decision has spread, as the director's own rounds show it (see
     * {@link Schedule.FetchPhase}): {@code NONE} if no decision has been sent for it (by any flow: a Commit, Stable,
     * Apply or CommitInvalidate); {@code DISSEMINATED} if one has, and every decision round sent for it (those, and
     * Reads) has finished, i.e. each of its requests has been delivered, dropped or failed, or its flow has crashed;
     * else {@code DECIDED}. A coordinator's own (local) processing of its request is not a message, so a decision a
     * coordinator has made but sent to no one is {@code NONE}. It may go back from {@code DISSEMINATED} to
     * {@code DECIDED} while a later round (e.g. an Apply, or a second recovery's Commit) is in flight.
     */
    FetchLevel fetchLevel(String txn)
    {
        List<Round> rounds = d.parts.decisionRounds(txn);
        boolean decided = false, inFlight = false;
        for (int i = 0, size = rounds.size() ; i < size ; ++i)
        {
            Round round = rounds.get(i);
            if (!round.kind.equals("READ")) decided = true;
            if (!inFlight && !isFinished(round)) inFlight = true;
            if (decided && inFlight) break;
        }
        return !decided ? FetchLevel.NONE : inFlight ? FetchLevel.DECIDED : FetchLevel.DISSEMINATED;
    }

    /** @return whether each of the round's requests has been delivered, dropped or failed, or its flow has crashed */
    private boolean isFinished(Round round)
    {
        ScheduleDirector.SFlow flow = d.byPartsFlow.get(round.flow);
        if (flow != null && flow.crashed)
            return true;
        if (round.delivered.size() + round.dropped.size() + round.failed.size() < round.sent.size())
            return false;
        for (Id id : round.sent.keySet())
        {
            if (!round.delivered.containsKey(id) && !round.dropped.containsKey(id) && !round.failed.containsKey(id))
                return false;
        }
        return true;
    }

    /** @return whether the schedule's fetch gate keeps this progress log run from running (only Waiting runs are gated) */
    private boolean isFetchGated(ProgressLogChoice run)
    {
        if (run.runKind != TxnStateKind.Waiting)
            return false;
        String txn = d.parts.label(run.txnId);
        Schedule.FetchPhase phase = fetchPhase(txn);
        String key = txn + "@" + run.node().id + "@" + phase;
        Boolean accepted = fetchDraws.get(key);
        if (accepted == null)
        {
            // one keyed draw per (transaction, node, phase): declined, the fetch waits for a later phase (or the tail)
            long h = d.mix(d.schedule.fetchSeed ^ d.mix(txn.hashCode() * 0x9E3779B97F4A7C15L ^ ((long) run.node().id << 8) ^ phase.ordinal()) ^ d.schedule.salt("fetch:" + txn + "@" + phase));
            double u = (h >>> 11) * 0x1.0p-53;
            accepted = u < d.schedule.fetchChances[phase.ordinal()];
            fetchDraws.put(key, accepted);
            d.counts.merge("fetch phase " + phase + (accepted ? " accepted" : " declined"), 1, Integer::sum);
        }
        return !accepted;
    }

    /** per (transaction, node, phase), whether its offered Waiting fetch may run */
    private final Map<String, Boolean> fetchDraws = new HashMap<>();


    /** @return the transaction's phase for the fetch gate (see {@link Schedule.FetchPhase}) */
    Schedule.FetchPhase fetchPhase(String txn)
    {
        FetchLevel level = fetchLevel(txn);
        if (level == FetchLevel.NONE) return Schedule.FetchPhase.UNDECIDED;
        if (level == FetchLevel.DISSEMINATED) return Schedule.FetchPhase.DISSEMINATED;
        for (Round round : d.parts.decisionRounds(txn))
            if (!round.kind.equals("COMMIT") && !round.kind.equals("COMMIT_INVALIDATE")) return Schedule.FetchPhase.STABLE_IN_FLIGHT;
        return Schedule.FetchPhase.COMMIT_IN_FLIGHT;
    }

    /**
     * As {@link #mayRunInTail}, but not a fetch the gate holds in the liveness tail: one of a transaction whose
     * decision has been sent but is still in flight ({@code DECIDED}). A fetch of a transaction for which no decision
     * has been sent ({@code NONE}) is a liveness action in the tail like any other: no decision exists for it to leak,
     * and with nothing scheduled able to proceed it may be the only way the transaction is resolved (a fetch that finds
     * no quorum knows it may infer its invalidation). Holding those until nothing else is offered starved them while
     * other entries were re-offered indefinitely (e.g. Waiting runs of a transaction blocked on the undecided one),
     * a livelock of the director's making ({@code DirectedBurnTest#testFetchGateTailDoesNotStarve}). Dissemination
     * in flight, by contrast, finishes by itself, so holding {@code DECIDED} fetches cannot starve them for long.
     */
    private boolean mayRunInTailUngated(Choice choice)
    {
        if (!mayRunInTail(choice))
            return false;
        if (!(choice instanceof ProgressLogChoice) || !isFetchGated((ProgressLogChoice) choice))
            return true;
        return fetchLevel(d.parts.label(((ProgressLogChoice) choice).txnId)) == FetchLevel.NONE;
    }

    /**
     * the liveness tail, once nothing scheduled can proceed: unscheduled messages, released holds, clients told or
     * lost, the clock, timeouts of crashed or lost requests, progress log runs, throttled releases, local timeouts
     */
    @Nullable Decision tail(DirectedSimulation simulation, Choices choices, List<InFlight> unscheduled, List<InFlight> throttled)
    {
        this.simulation = simulation;
        if (!unscheduled.isEmpty())
        {
            InFlight message = tailPick(unscheduled);
            if (d.countUnscheduled)
            {
                Round round = message.isFromClient() ? null : d.parts.round(message);
                d.counts.merge("unscheduled of " + (round == null ? "client" : round.flow.kind + (d.flowOf(round.flow) == null ? "" : " (scheduled flow)") + " " + round.kind.replaceAll("#\\d+$", "")), 1, Integer::sum);
            }
            return d.count(d.deliver(message, "unscheduled", null));
        }
        // a client whose transaction's outcome a reachable replica knows learns it (as a client polling any node would),
        // before we advance the clock (e.g. its coordinator may be isolated, or have crashed)
        for (int op = 0 ; op < d.coordinators.length ; ++op)
        {
            if (!d.context.isComplete(op) && d.context.notifyClient(op, node -> !d.isolated.containsKey(node)))
            {
                d.counts.merge("client told by replica", 1, Integer::sum);
                return d.redecide(simulation, choices);
            }
            // a transaction no reachable node can complete (e.g. known only to its isolated coordinator) is lost to its client
            if (!d.context.isComplete(op) && d.context.giveUpIfUnknown(op, node -> !d.isolated.containsKey(node)))
            {
                d.counts.merge("client lost", 1, Integer::sum);
                return d.redecide(simulation, choices);
            }
        }
        if (choices.canAdvance)
            return Decision.ADVANCE;
        if (simulation.isWorkComplete())
            return null;

        // a crashed coordinator's awaited replies time out first, so that its client learns to ask for the outcome
        // elsewhere (anything the coordinator then sends is dropped)
        for (AwaitingReply awaiting : choices.awaitingReplies)
        {
            Round round = awaiting.isClientPoll() ? null : d.parts.round(awaiting);
            ScheduleDirector.SFlow flow = round == null ? null : d.flowOf(round.flow);
            if (flow != null && flow.crashed)
                return d.count(Decision.of(awaiting, TIMEOUT, "tail crashed timeout"));
        }
        // a reply lost to isolation times out (whoever awaits it, including a client's poll), once its node is not isolated
        for (AwaitingReply awaiting : choices.awaitingReplies)
        {
            if (!d.isolated.containsKey(awaiting.node()) && d.lost.remove(d.requestKey(awaiting.node(), awaiting.messageId())))
                return d.count(Decision.of(awaiting, TIMEOUT, "tail lost timeout"));
        }
        // pick fairly between the benign liveness actions and releasing a throttled poll
        Decision tail = unstall(choices, this::mayRunInTailUngated);
        Decision release = throttled.isEmpty() ? null : Decision.of(tailPick(throttled), DELIVER, "release throttled");
        Decision pick = tail == null ? release : release == null || keyedCoin("release", d.schedule.tailActionChance) ? tail : release;
        if (pick == release && pick != null)
            return d.count(pick);
        if (tail != null)
            return d.count(Decision.of(tail.choice, tail.verb, "tail " + tail.choice.kind()));
        {
            // nothing else can proceed, so a gated fetch runs (work-conserving)
            Decision gated = unstall(choices, this::mayRunInTail);
            if (gated != null)
                return d.count(Decision.of(gated.choice, gated.verb, "tail gated " + gated.choice.kind()));
        }
        if (!choices.timeouts.isEmpty())
            return d.count(Decision.of(tailPick(choices.timeouts), FIRE, "tail local timeout"));
        return null;
    }

    /**
     * The benign liveness actions (as {@link accord.test.impl.directed.BenignDirector#unstall} offers them, picked here
     * by key, R-simplify.md P2): a category among those present (timing out an awaited reply, running a Waiting or a
     * Home progress log entry, firing a local timeout), then for timeouts the awaiting callback's kind (so that polls
     * re-sent indefinitely do not starve other callbacks' timeouts), then the member; each by {@link #keyedPick}.
     */
    private @Nullable Decision unstall(Choices choices, java.util.function.Predicate<Choice> permit)
    {
        List<AwaitingReply> timeouts = new java.util.ArrayList<>();
        for (AwaitingReply awaiting : choices.awaitingReplies) if (permit.test(awaiting)) timeouts.add(awaiting);
        List<ProgressLogChoice> waiting = new java.util.ArrayList<>(), home = new java.util.ArrayList<>();
        for (ProgressLogChoice run : choices.progressLog)
        {
            if (!permit.test(run)) continue;
            if (run.runKind == TxnStateKind.Waiting) waiting.add(run);
            else if (run.runKind == TxnStateKind.Home) home.add(run);
        }
        List<accord.test.impl.directed.Choice> fire = new java.util.ArrayList<>();
        for (accord.test.impl.directed.Choice timeout : choices.timeouts) if (permit.test(timeout)) fire.add(timeout);
        // (homeRuns=GENES, R-tail.md P2: Home entries of transactions whose scheduled runs are pending only at the
        //  protocol share, a keyed coin per pick, or if nothing else is present)
        if (d.schedule.homeRuns == Schedule.HomeRuns.GENES && !home.isEmpty())
        {
            List<ProgressLogChoice> fallback = new java.util.ArrayList<>();
            for (ProgressLogChoice run : home)
            {
                int op = d.opOfTxnId(run.txnId);
                if (op < 0 || !d.homePending(op)) fallback.add(run);
            }
            if (fallback.size() < home.size())
            {
                boolean protocol = keyedCoin("home-protocol", d.schedule.homeProtocolShare);
                if (!protocol && (!fallback.isEmpty() || !timeouts.isEmpty() || !waiting.isEmpty() || !fire.isEmpty())) home = fallback;
                else d.counts.merge(protocol ? "tail home protocol share" : "tail home pending, nothing else", 1, Integer::sum);
            }
        }
        List<String> categories = new java.util.ArrayList<>(4);
        if (!timeouts.isEmpty()) categories.add("timeout");
        if (!waiting.isEmpty()) categories.add("waiting");
        if (!home.isEmpty()) categories.add("home");
        if (!fire.isEmpty()) categories.add("fire");
        String category = keyedPick(categories, c -> "category:" + c);
        if (category == null) return null;
        switch (category)
        {
            case "timeout":
            {
                List<String> kinds = new java.util.ArrayList<>();
                for (AwaitingReply awaiting : timeouts)
                {
                    String kind = awaiting.callback().getClass().getName();
                    if (!kinds.contains(kind)) kinds.add(kind);
                }
                String kind = keyedPick(kinds, k -> "callback:" + k);
                List<AwaitingReply> ofKind = new java.util.ArrayList<>();
                for (AwaitingReply awaiting : timeouts) if (awaiting.callback().getClass().getName().equals(kind)) ofKind.add(awaiting);
                return Decision.of(keyedPick(ofKind, this::tailKey), TIMEOUT, "unstall");
            }
            case "waiting": return Decision.of(keyedPick(waiting, this::tailKey), Choice.Verb.RUN, "unstall");
            case "home":
            {
                // (homeCoordChance < 1: at a node coordinating a key-sharing transaction only by a keyed coin, if another node's entry exists)
                if (d.schedule.homeCoordChance < 1f)
                {
                    List<ProgressLogChoice> away = new java.util.ArrayList<>();
                    for (ProgressLogChoice run : home)
                    {
                        int op = d.opOfTxnId(run.txnId);
                        if (op < 0 || !d.keySharingCoordinators(op).contains(run.node())) away.add(run);
                    }
                    if (!away.isEmpty() && away.size() < home.size() && !keyedCoin("home-coord", d.schedule.homeCoordChance))
                    {
                        d.counts.merge("tail home away from coordinators", 1, Integer::sum);
                        home = away;
                    }
                }
                ProgressLogChoice run = keyedPick(home, this::tailKey);
                int op = d.opOfTxnId(run.txnId);
                d.homeOrigin.put(run.node() + ":" + op, op >= 0 && d.homePending(op) ? "tail pending" : "tail");
                {
                    // (measurement: why the tail runs this Home entry: its transaction's state then)
                    String why = homeWhy(op, run);
                    d.homeWhy.put(run.node() + ":" + op, why);
                    d.counts.merge("tail home why " + why, 1, Integer::sum);
                    String known = homeKnown(op, run);
                    d.homeKnown.put(run.node() + ":" + op, known);
                    d.counts.merge("tail home known " + known, 1, Integer::sum);
                }
                d.counts.merge("tail home at " + (op < 0 ? "an unplanned transaction's node" : d.keySharingCoordinators(op).contains(run.node()) ? "a coordinator" : "another node"), 1, Integer::sum);
                return Decision.of(run, Choice.Verb.RUN, "unstall");
            }
            default: return Decision.of(keyedPick(fire, this::tailKey), FIRE, "unstall");
        }
    }

    /**
     * (measurement) a Home entry's transaction state as the tail runs it: whose client is waiting (its own, or only
     * other transactions'), whether its original coordinator crashed, how far its decision went (none sent; sent, not
     * delivered to this node; delivered to it) and whether a planned recovery of it started
     */
    String homeWhy(int op, ProgressLogChoice run)
    {
        if (op < 0) return "unplanned transaction";
        boolean own = !d.context.isComplete(op);
        String coord = d.coordinatorCrashedAt(op) >= 0 ? "coord crashed" : "coord live";
        String label = d.parts.label(run.txnId);
        boolean sent = false, atNode = false;
        for (Round r : d.parts.decisionRounds(label))
        {
            if (r.kind.equals("READ")) continue;
            sent = true;
            atNode |= r.delivered.containsKey(run.node());
        }
        boolean recStarted = false;
        for (ScheduleDirector.SFlow f : d.flows)
            if (f.genes.op == op && f.genes.type == Schedule.FlowType.REC && f.start.done) recStarted = true;
        return (own ? "own client waiting" : "other client waiting") + ", " + coord + ", decision " + (!sent ? "none sent" : atNode ? "at node" : "sent, not at node") + ", " + (recStarted ? "rec started" : "no rec started");
    }

    /** the simulation of the latest {@link #tail} call (for measurement) */
    private DirectedSimulation simulation;

    /**
     * (measurement) what the replicas know of a Home entry's transaction as the tail runs it: the furthest status at a
     * reachable node (undecided, committed, stable, preapplied, applied, truncated, invalidated), this node's, and
     * whose client is waiting
     */
    String homeKnown(int op, ProgressLogChoice run)
    {
        String[] names = { "undecided", "committed", "stable", "preapplied", "applied", "truncated", "invalidated" };
        int[] best = { -1, -1 };
        accord.test.impl.directed.LocalCommands.forEach(simulation.nodes().values(), run.txnId, (node, store, txnId, command) -> {
            if (d.isolated.containsKey(node.id())) return;
            accord.primitives.SaveStatus st = command.saveStatus();
            int rank = st.is(accord.primitives.Status.Invalidated) ? 6 : st.is(accord.primitives.Status.Truncated) ? 5
                     : st.hasBeen(accord.primitives.Status.Applied) ? 4 : st.hasBeen(accord.primitives.Status.PreApplied) ? 3
                     : st.hasBeen(accord.primitives.Status.Stable) ? 2 : st.hasBeen(accord.primitives.Status.Committed) ? 1 : 0;
            best[0] = Math.max(best[0], rank);
            if (node.id().equals(run.node())) best[1] = Math.max(best[1], rank);
        });
        String own = op < 0 ? "unplanned" : !d.context.isComplete(op) ? "own client waiting" : "other client waiting";
        return (best[0] < 0 ? "none" : names[best[0]]) + " (here " + (best[1] < 0 ? "none" : names[best[1]]) + "), " + own;
    }

    /** a keyed coin (true with the given chance): of {@link Schedule#tailSeed}, the name and how often it has been tossed */
    private boolean keyedCoin(String name, float chance)
    {
        return Schedule.unitOf(d.mix(d.schedule.tailSeed ^ d.mix(name.hashCode() * 0x9E3779B97F4A7C15L + ++picks))) < chance;
    }

    /** the liveness tail's pick among throttled releases and local timeouts (see {@link #keyedPick}) */
    private <C extends accord.test.impl.directed.Choice> C tailPick(List<C> candidates)
    {
        d.counts.merge("tail keyed pick", 1, Integer::sum);
        return keyedPick(candidates, this::tailKey);
    }

    /**
     * The candidate whose key, with {@link Schedule#tailSeed} and the number of the pick (the tail's own count),
     * hashes least (the first such on a tie): uniform among the candidates' keys at each pick, as a function of their
     * stable keys and not of the director's stream. (Each pick re-draws every key's hash: a hash kept between picks
     * until its key is picked starves keys that drew high, which more than doubled the tail's decisions.)
     */
    private <C> @Nullable C keyedPick(List<C> candidates, java.util.function.Function<? super C, String> key)
    {
        C best = null;
        long least = Long.MAX_VALUE, pick = ++picks;
        for (C candidate : candidates)
        {
            long h = d.mix(d.schedule.tailSeed ^ d.mix(key.apply(candidate).hashCode() * 0x9E3779B97F4A7C15L + pick)) >>> 1;
            if (best == null || h < least) { best = candidate; least = h; }
        }
        return best;
    }

    /**
     * the key of a tail candidate, stable across runs: a message's or awaited reply's round (if any), endpoints and
     * type or callback; a progress log entry's node, store, transaction and kind; a timeout's description (its node and type)
     */
    private String tailKey(accord.test.impl.directed.Choice candidate)
    {
        if (candidate instanceof AwaitingReply)
        {
            AwaitingReply awaiting = (AwaitingReply) candidate;
            Round round = awaiting.isClientPoll() ? null : d.parts.round(awaiting);
            String of = round == null ? "client" : round.flow.label(Integer.MAX_VALUE) + '/' + round.kind + '#' + round.occurrence;
            return of + ':' + awaiting.node() + "<-" + awaiting.to() + ':' + awaiting.callback().getClass().getSimpleName();
        }
        if (candidate instanceof ProgressLogChoice)
        {
            // ProgressLog{node:store:txnId:kind:...}: without the progress, which changes as it runs
            String description = candidate.describe();
            int end = -1;
            for (int i = 0 ; i < 4 && end < description.length() ; ++i)
                end = description.indexOf(':', end + 1) < 0 ? description.length() : description.indexOf(':', end + 1);
            return description.substring(0, end);
        }
        if (!(candidate instanceof InFlight))
            return candidate.describe();
        InFlight message = (InFlight) candidate;
        Round round = message.isFromClient() ? null : d.parts.round(message);
        String of = round == null ? "client" : round.flow.label(Integer.MAX_VALUE) + '/' + round.kind + '#' + round.occurrence;
        return of + ':' + message.src() + "->" + message.dst() + ':' + message.message().getClass().getSimpleName();
    }

    /**
     * Liveness actions once nothing scheduled can proceed: not clients' polls, nor local timeouts (a last resort)
     */
    private boolean mayRunInTail(Choice choice)
    {
        if (choice instanceof DirectedTimeouts.LocalTimeout || d.isolated.containsKey(choice.node()))
            return false;
        return !(choice instanceof AwaitingReply) || !((AwaitingReply) choice).isClientPoll();
    }
}
