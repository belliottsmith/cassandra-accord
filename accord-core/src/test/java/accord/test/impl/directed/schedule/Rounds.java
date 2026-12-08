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

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import javax.annotation.Nullable;

import accord.impl.basic.Packet;
import accord.impl.basic.Pending;
import accord.impl.basic.RecurringPendingRunnable;
import accord.local.Node.Id;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginInvalidation;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.MessageType;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.TxnId;
import accord.test.impl.directed.Choice;
import accord.test.impl.directed.DirectedNetwork;
import accord.test.impl.directed.DirectedNetwork.AwaitingReply;
import accord.test.impl.directed.DirectedNetwork.InFlight;
import accord.test.impl.directed.DirectedSimulation;
import accord.test.impl.directed.DirectedSimulation.Decision;
import accord.test.impl.directed.DirectedSimulation.ProgressLogChoice;
import accord.test.impl.directed.DirectedTimeouts;
import accord.utils.MessageTask;

/**
 * Classifies every choice of a directed run by the {@link Flow} and {@link Round} it belongs to, and records the run's
 * rounds, flows and decisions (see plans/archive/REFACTOR_PLAN.md, stage 0).
 *
 * Attribution is by root cause: every task and message carries the root event that (transitively) caused it
 * ({@link Pending#origin}): a client's request; a decision's choice ({@link DirectedSimulation.Origin}: a progress log run,
 * a local timeout, an awaited reply timing out); the director itself ({@link DirectedSimulation.Origin#DIRECTOR}, e.g.
 * applying a topology change); or recurring timed work. Each root begins a flow (a timed out reply continues its
 * request's flow), so a replica's reply, and a coordinator's next round, belong to the flow that sent the request,
 * however much later the work runs. Replies are always attributed to their request's round, whatever caused them to
 * be sent (e.g. a read answered once another transaction applied). A transaction's original coordination begun by
 * other means (e.g. a sync point coordinated by timed work) is that transaction's {@link Flow.Kind#COORD} flow.
 *
 * Observes only: attaching it does not affect the run.
 */
public class Rounds implements DirectedNetwork.Listener, DirectedSimulation.DecisionListener
{
    /** a decision of the run, as classified */
    public static final class DecisionRecord
    {
        public final long call;
        /** the verb, or {@code ADVANCE} for a clock advance (or the end of the run) */
        public final String verb;
        public final String category;
        public final @Nullable Choice.Kind choiceKind;
        /** the key of the choice (see {@link #classify}), or null if it could not be classified */
        public final @Nullable String key;
        /** the flow to which the decision belongs (begun by it, for a start event) */
        public final Flow flow;
        /** whether the decision began its flow */
        public final boolean isStart;

        DecisionRecord(long call, String verb, String category, @Nullable Choice.Kind choiceKind, @Nullable String key, Flow flow, boolean isStart)
        {
            this.call = call;
            this.verb = verb;
            this.category = category;
            this.choiceKind = choiceKind;
            this.key = key;
            this.flow = flow;
            this.isStart = isStart;
        }

        @Override
        public String toString()
        {
            return call + " " + verb + " " + (key == null ? "?" : key) + " [" + category + "]" + (isStart ? " start " + flow : "");
        }
    }

    private static final class RequestKey
    {
        final Id from;
        final long messageId;

        RequestKey(Id from, long messageId)
        {
            this.from = from;
            this.messageId = messageId;
        }

        @Override public boolean equals(Object o)
        {
            if (!(o instanceof RequestKey)) return false;
            RequestKey that = (RequestKey) o;
            return messageId == that.messageId && from.equals(that.from);
        }

        @Override public int hashCode() { return 31 * from.hashCode() + Long.hashCode(messageId); }
    }

    private static final class RoundId
    {
        final Flow flow;
        final @Nullable String txn;
        final int ballot;
        final String kind;

        RoundId(Flow flow, @Nullable String txn, int ballot, String kind)
        {
            this.flow = flow;
            this.txn = txn;
            this.ballot = ballot;
            this.kind = kind;
        }

        @Override public boolean equals(Object o)
        {
            if (!(o instanceof RoundId)) return false;
            RoundId that = (RoundId) o;
            return flow == that.flow && ballot == that.ballot && Objects.equals(txn, that.txn) && kind.equals(that.kind);
        }

        @Override public int hashCode() { return Objects.hash(System.identityHashCode(flow), txn, ballot, kind); }
    }

    private final Function<TxnId, String> labeller;
    private final Function<Id, String> coordinatorOf;
    private final Map<TxnId, String> labels = new HashMap<>();

    /** the keys of progress log entries (see {@link #classify}), while {@link #labels} has {@link #progressLogKeysLabelled} entries */
    private final Map<ProgressLogKey, String> progressLogKeys = new HashMap<>();
    private int progressLogKeysLabelled = -1;

    private static final class ProgressLogKey
    {
        final Id node;
        final TxnId txnId;
        final accord.impl.progresslog.TxnStateKind kind;

        ProgressLogKey(Id node, TxnId txnId, accord.impl.progresslog.TxnStateKind kind)
        {
            this.node = node;
            this.txnId = txnId;
            this.kind = kind;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof ProgressLogKey)) return false;
            ProgressLogKey that = (ProgressLogKey) o;
            return node.equals(that.node) && txnId.equals(that.txnId) && kind == that.kind;
        }

        @Override
        public int hashCode()
        {
            return (node.hashCode() * 31 + txnId.hashCode()) * 31 + kind.ordinal();
        }
    }
    private int unlabelledSyncPoints, unlabelledOthers;

    private final Flow clock = new Flow(Flow.Kind.CLOCK, null, null, null, 0, null);
    private final Flow director = new Flow(Flow.Kind.DIRECTOR, null, null, null, 0, null);
    private final Flow unknown = new Flow(Flow.Kind.UNKNOWN, null, null, null, 0, null);
    private final Map<String, Flow> topologyFlows = new HashMap<>();
    private final Map<String, Flow> clientPolls = new HashMap<>();
    private final Map<Long, Flow> submissions = new HashMap<>();
    /** the flows begun by the roots of work (see {@link #flowOfRoot}): a client's request packet, or a decision's choice */
    private final Map<Object, Flow> roots = new java.util.IdentityHashMap<>();
    /** the original coordination of transactions begun by other flows (e.g. sync points), by label */
    private final Map<String, Flow> coordinations = new HashMap<>();
    /** the number of flows of each kind begun per transaction label (null for flows without one) */
    private final Map<String, EnumMap<Flow.Kind, Integer>> flowCounts = new HashMap<>();
    private final Map<TxnId, Map<Ballot, Integer>> ballots = new HashMap<>();

    private final Map<RequestKey, Round> requests = new HashMap<>();
    /** {@link #roundOf}'s results by message (found rounds only; cleared if a request key is ever remapped): the
     *  schedule director looks up every in-flight message's round at every decision */
    private final Map<InFlight, Round> roundByMessage = new java.util.IdentityHashMap<>();
    private final Map<RoundId, Round> latest = new HashMap<>();

    /** the decision being applied, and its flow (to which messages it causes to be sent are attributed) */
    private long call = -1;

    /** @return the call of the decision being taken (see {@link #beforeDecide}) */
    public long call() { return call; }
    private @Nullable Decision decision;
    private Flow cause = unknown;

    public final List<Flow> flows = new ArrayList<>();
    public final List<Round> rounds = new ArrayList<>();
    /** each flow's latest round (the last of {@link #rounds} sent by it) */
    private final Map<Flow, Round> latestOfFlow = new java.util.IdentityHashMap<>();
    /** incremented whenever a flow's transaction label is set after its creation (labels of its rounds may change) */
    private int labelEpoch;
    /** incremented whenever a request key is remapped to another round */
    private int remapEpoch;
    public final List<DecisionRecord> decisions = new ArrayList<>();

    /** the kinds of round that carry or follow from a transaction's decision (see {@link #decisionRounds}) */
    private static final java.util.Set<String> DECISION_KINDS = java.util.Set.of("COMMIT", "COMMIT_INVALIDATE", "STABLE_THEN_READ", "READ", "APPLY", "APPLY_THEN_WAIT_UNTIL_APPLIED");
    /** per transaction label, the rounds of {@link #DECISION_KINDS} sent for it (by any flow), in the order sent */
    private final Map<String, List<Round>> decisionRounds = new HashMap<>();

    /**
     * @param labeller the label of a transaction (e.g. {@code T0} for the scenario's first plan), or null if it has
     *                 none, in which case it is labelled by kind and order of appearance ({@code S0} for sync points,
     *                 {@code X0} for others)
     * @param coordinatorOf the label of the (first) transaction the node is to coordinate, or null if none; so that
     *                      roles are stable before that transaction is issued (see {@link #role})
     */
    public Rounds(Function<TxnId, String> labeller, Function<Id, String> coordinatorOf)
    {
        this.labeller = labeller;
        this.coordinatorOf = coordinatorOf;
    }

    /**
     * Attach to a simulation once its workload begins (so that startup is not recorded)
     */
    public static Rounds attach(DirectedSimulation simulation, Function<TxnId, String> labeller, Function<Id, String> coordinatorOf)
    {
        Rounds parts = new Rounds(labeller, coordinatorOf);
        simulation.network().addListener(parts);
        simulation.addDecisionListener(parts);
        return parts;
    }

    /*
     * Classification
     */

    /**
     * @return a key for the choice, stable across runs of the same configuration: for a message, its round's
     *         key ({@link Round#key}, suffixed {@code <} for a reply); for an awaited reply, its request's round's key
     *         suffixed {@code ?}; for a client's submission, a progress log entry or a local timeout, the start event
     *         it would be; or null if the choice cannot be classified (e.g. a message sent before we were attached)
     */
    public @Nullable String classify(Choice choice)
    {
        if (choice instanceof InFlight)
        {
            InFlight message = (InFlight) choice;
            if (message.isFromClient())
                return "C" + message.packet.requestId + ".SUBMIT";
            Round round = roundOf(message);
            return round == null ? null : round.key(Integer.MAX_VALUE) + (message.isReply() ? "<" : "");
        }
        if (choice instanceof AwaitingReply)
        {
            AwaitingReply awaiting = (AwaitingReply) choice;
            Round round = requests.get(new RequestKey(awaiting.node(), awaiting.messageId()));
            return round == null ? null : round.key(Integer.MAX_VALUE) + "?";
        }
        if (choice instanceof ProgressLogChoice)
        {
            // (cached per entry, as the scheduler classifies every offered entry at every decision: a key depends only
            // on the transactions labelled so far, see role, so the cache is kept while no other is labelled)
            ProgressLogChoice run = (ProgressLogChoice) choice;
            if (progressLogKeysLabelled != labels.size())
            {
                progressLogKeys.clear();
                progressLogKeysLabelled = labels.size();
            }
            ProgressLogKey key = new ProgressLogKey(run.node(), run.txnId, run.runKind);
            String classified = progressLogKeys.get(key);
            if (classified == null)
            {
                classified = label(run.txnId) + '.' + run.runKind.name().toUpperCase() + '@' + role(run.node(), run.txnId);
                if (progressLogKeysLabelled == labels.size())
                    progressLogKeys.put(key, classified);
            }
            return classified;
        }
        if (choice instanceof DirectedSimulation.StartChoice)
            return label(choice.txnId()) + ".START@" + role(choice.node(), choice.txnId());
        if (choice instanceof DirectedTimeouts.LocalTimeout)
            return "LOCAL_TIMEOUT(" + timeoutClass((DirectedTimeouts.LocalTimeout) choice) + ")@" + choice.node();
        return null;
    }

    /**
     * @return the rounds sent for transaction {@code txn} (a label) that carry or follow from its decision (Commit,
     *         Stable, CommitInvalidate, Read, Apply), by any flow, in the order sent
     */
    public List<Round> decisionRounds(String txn)
    {
        List<Round> rounds = decisionRounds.get(txn);
        return rounds == null ? List.of() : rounds;
    }

    /** @return the flow's latest round (the last sent by it), or null if it has sent none */
    public @Nullable Round latestOf(Flow flow)
    {
        return latestOfFlow.get(flow);
    }

    /**
     * @return the rounds of the transaction (a label, as {@link Roles#labelOf}) and kind, in the order sent (the index
     *         itself: not to be modified). The index is extended by the rounds added since (rounds are only appended,
     *         and their kinds are fixed), and rebuilt if a flow's label has been set since (its rounds' labels change)
     */
    public List<Round> roundsOf(String label, Levels.RoundKind kind)
    {
        if (roundsIndex == null || labelEpoch != roundsIndexEpoch)
        {
            roundsIndex = new HashMap<>();
            roundsIndexSize = 0;
            roundsIndexEpoch = labelEpoch;
        }
        for (int n = rounds.size() ; roundsIndexSize < n ; ++roundsIndexSize)
        {
            Round round = rounds.get(roundsIndexSize);
            String of = Roles.labelOf(round);
            if (of == null) continue;
            roundsIndex.computeIfAbsent(of, ignore -> new java.util.EnumMap<>(Levels.RoundKind.class))
                       .computeIfAbsent(round.roundKind, ignore -> new ArrayList<>()).add(round);
        }
        Map<Levels.RoundKind, List<Round>> byKind = roundsIndex.get(label);
        List<Round> of = byKind == null ? null : byKind.get(kind);
        return of == null ? List.of() : of;
    }
    private @Nullable Map<String, Map<Levels.RoundKind, List<Round>>> roundsIndex;
    private int roundsIndexEpoch = -1;
    private int roundsIndexSize;

    /** @return a counter that changes whenever a request key is remapped to another round (messages' rounds may change) */
    public int remapEpoch()
    {
        return remapEpoch;
    }

    /** @return a counter that changes whenever a flow's transaction label is set after its creation */
    public int labelEpoch()
    {
        return labelEpoch;
    }

    /**
     * @return the round a message belongs to (for a reply, its request's), or null if unknown (e.g. a client's request)
     */
    public @Nullable Round round(InFlight message)
    {
        return message.isFromClient() ? null : roundOf(message);
    }

    /**
     * @return the round of the request whose reply is awaited, or null if unknown
     */
    public @Nullable Round round(AwaitingReply awaiting)
    {
        return requests.get(new RequestKey(awaiting.node(), awaiting.messageId()));
    }

    /**
     * @return the flow the choice began, if a decision made it (a client's submission, a progress log run, a local timeout)
     */
    public @Nullable Flow flowBegunBy(Choice choice)
    {
        if (choice instanceof InFlight && ((InFlight) choice).isFromClient())
            return roots.get(((InFlight) choice).packet);
        Flow flow = roots.get(choice);
        return flow == null || choice instanceof AwaitingReply ? null : flow;
    }

    private @Nullable Round roundOf(InFlight message)
    {
        Round round = roundByMessage.get(message);
        if (round != null)
            return round;
        round = message.isReply() ? requests.get(new RequestKey(message.dst(), message.requestId()))
                                  : requests.get(new RequestKey(message.src(), message.requestId()));
        if (round != null)
            roundByMessage.put(message, round);
        return round;
    }

    /**
     * @return the label of the transaction (see {@link #Rounds})
     */
    public String label(TxnId txnId)
    {
        String label = labels.get(txnId);
        if (label == null)
        {
            label = labeller.apply(txnId);
            if (label == null)
                label = txnId.isSyncPoint() ? "S" + unlabelledSyncPoints++ : "X" + unlabelledOthers++;
            labels.put(txnId, label);
        }
        return label;
    }

    /**
     * @return the TxnIds of the labelled transactions seen (e.g. {@code T0}), by label
     */
    public Map<String, TxnId> txnIds()
    {
        Map<String, TxnId> txnIds = new java.util.TreeMap<>();
        for (Map.Entry<TxnId, String> e : labels.entrySet())
            txnIds.put(e.getValue(), e.getKey());
        return txnIds;
    }

    /**
     * @return the role of the node relative to the transaction: {@code coord} if its coordinator, {@code coord:<label>}
     *         if the coordinator of another (labelled) transaction, else {@code n}
     */
    public String role(Id node, TxnId txnId)
    {
        if (txnId.node.equals(node))
            return "coord";
        String coordinates = coordinatorOf.apply(node);
        if (coordinates != null && !coordinates.equals(label(txnId)))
            return "coord:" + coordinates;
        for (Map.Entry<TxnId, String> e : labels.entrySet())
        {
            if (!e.getKey().equals(txnId) && e.getKey().node.equals(node) && isPlanLabel(e.getValue()))
                return "coord:" + e.getValue();
        }
        return "n";
    }

    private static boolean isPlanLabel(String label)
    {
        return label.startsWith("T");
    }

    static String timeoutClass(DirectedTimeouts.LocalTimeout timeout)
    {
        Class<?> c = timeout.timeout().getClass();
        Class<?> enclosing = c.getEnclosingClass();
        String name = c.getSimpleName().isEmpty() ? "anonymous" : c.getSimpleName();
        return enclosing == null ? name : enclosing.getSimpleName() + '.' + name;
    }

    private static String kindOf(Message message)
    {
        String description = MessageTask.description(message);
        if (description != null)
            return description;
        MessageType type = message.type();
        String name = type == null ? message.getClass().getSimpleName() : type.toString();
        return name.endsWith("_REQ") ? name.substring(0, name.length() - 4) : name;
    }

    private static Ballot ballotOf(Request request)
    {
        if (request instanceof Accept) return ((Accept) request).ballot;
        if (request instanceof Accept.NotAccept) return ((Accept.NotAccept) request).ballot;
        if (request instanceof Commit) return ((Commit) request).ballot;
        if (request instanceof Apply) return ((Apply) request).ballot;
        if (request instanceof BeginRecovery) return ((BeginRecovery) request).ballot;
        if (request instanceof BeginInvalidation) return ((BeginInvalidation) request).ballot;
        return Ballot.ZERO;
    }

    private int ballotIndex(@Nullable TxnId txnId, Ballot ballot)
    {
        if (txnId == null || ballot.equals(Ballot.ZERO))
            return 0;
        Map<Ballot, Integer> indices = ballots.computeIfAbsent(txnId, ignore -> new HashMap<>());
        return indices.computeIfAbsent(ballot, ignore -> indices.size() + 1);
    }

    private Flow begin(Flow.Kind kind, @Nullable Id node, @Nullable TxnId txnId, @Nullable String detail)
    {
        String txn = txnId == null ? null : label(txnId);
        int index = flowCounts.computeIfAbsent(txn == null ? "" : txn, ignore -> new EnumMap<>(Flow.Kind.class)).merge(kind, 1, Integer::sum);
        Flow flow = new Flow(kind, node, txn, txnId == null || node == null ? null : role(node, txnId), index, detail);
        flows.add(flow);
        return flow;
    }

    /*
     * Decisions
     */

    @Override
    public void beforeDecide(long call)
    {
        this.call = call;
        this.decision = null;
        this.cause = director;
    }

    @Override
    public void onDecision(long call, @Nullable Decision decision)
    {
        this.call = call;
        this.decision = decision;
        if (decision == null || decision.choice == null)
        {
            cause = clock;
            decisions.add(new DecisionRecord(call, "ADVANCE", decision == null ? "none" : decision.category, null, null, clock, false));
            return;
        }

        Choice choice = decision.choice;
        String key = classify(choice);
        boolean isStart = false;
        Flow flow;
        if (choice instanceof InFlight)
        {
            InFlight message = (InFlight) choice;
            if (message.isFromClient())
            {
                flow = submissions.computeIfAbsent(message.packet.requestId, ignore -> {
                    Flow coord = new Flow(Flow.Kind.COORD, message.dst(), null, null, 0, null);
                    flows.add(coord);
                    return coord;
                });
                isStart = true;
                roots.put(message.packet, flow);
            }
            else
            {
                Round round = roundOf(message);
                flow = round == null ? unknown : round.flow;
            }
        }
        else if (choice instanceof AwaitingReply)
        {
            AwaitingReply awaiting = (AwaitingReply) choice;
            Round round = requests.get(new RequestKey(awaiting.node(), awaiting.messageId()));
            flow = round == null ? unknown : round.flow;
            roots.put(choice, flow);
            if (round != null)
            {
                if (decision.verb == Choice.Verb.TIMEOUT) round.timedOut.putIfAbsent(awaiting.to(), call);
                else if (decision.verb == Choice.Verb.SLOW) round.slow.putIfAbsent(awaiting.to(), call);
            }
        }
        else if (choice instanceof ProgressLogChoice)
        {
            ProgressLogChoice run = (ProgressLogChoice) choice;
            Flow.Kind kind;
            switch (run.runKind)
            {
                default: throw new AssertionError("Unhandled " + run.runKind);
                case Home: kind = Flow.Kind.HOME; break;
                case Waiting: kind = Flow.Kind.WAITING; break;
            }
            flow = begin(kind, run.node(), run.txnId, null);
            isStart = true;
            roots.put(choice, flow);
        }
        else if (choice instanceof DirectedSimulation.StartChoice)
        {
            // (a recovery the director begins itself: a Home flow, as if its node's progress log had begun it)
            flow = begin(Flow.Kind.HOME, choice.node(), choice.txnId(), null);
            isStart = true;
            roots.put(choice, flow);
        }
        else if (choice instanceof DirectedTimeouts.LocalTimeout)
        {
            flow = begin(Flow.Kind.LOCAL_TIMEOUT, choice.node(), null, timeoutClass((DirectedTimeouts.LocalTimeout) choice));
            isStart = true;
            roots.put(choice, flow);
        }
        else
        {
            flow = unknown;
        }
        cause = flow;
        decisions.add(new DecisionRecord(call, decision.verb.name(), decision.category, choice.kind(), key, flow, isStart));
    }

    /**
     * @return the flow begun by the root of the work now running (see {@link Pending#origin}), or the flow of the
     *         decision being applied if there is no active root
     */
    private Flow flowOfRoot(@Nullable Pending root)
    {
        if (root == null)
            return cause;
        if (root instanceof DirectedSimulation.Origin)
        {
            Choice choice = ((DirectedSimulation.Origin) root).choice;
            return choice == null ? director : roots.getOrDefault(choice, unknown);
        }
        if (root instanceof Packet)
            return roots.getOrDefault(root, unknown);
        if (root instanceof RecurringPendingRunnable)
            return clock;
        // anonymous (e.g. work begun before we were attached): attribute to the decision being applied
        return cause;
    }

    /*
     * Messages
     */

    @Override
    public void onSend(InFlight message)
    {
        if (message.isFromClient())
            return;

        if (message.isReply())
        {
            Round round = roundOf(message);
            if (round != null)
            {
                round.replied.putIfAbsent(message.src(), call);
                String reply = message.message().getClass().getSimpleName();
                if (!reply.endsWith("Ok") && !reply.equals("SimpleReply")) round.replyKind.putIfAbsent(message.src(), reply);
                if (message.message() instanceof accord.messages.PreAccept.PreAcceptOk)
                {
                    accord.messages.PreAccept.PreAcceptOk ok = (accord.messages.PreAccept.PreAcceptOk) message.message();
                    round.fastVote.putIfAbsent(message.src(), ok.witnessedAt.compareTo(ok.txnId) == 0);
                    round.rejectedVote.putIfAbsent(message.src(), ok.witnessedAt.is(accord.primitives.Timestamp.Flag.REJECTED));
                }
            }
            return;
        }

        Request request = (Request) message.message();
        TxnId txnId = request.primaryTxnId();
        Ballot ballot = ballotOf(request);
        Flow flow = flowOfRoot(Pending.Global.activeOriginOrNull());
        if (DirectedNetwork.isClientPoll(message.awaiting()))
        {
            String label = txnId == null ? "?" : label(txnId);
            flow = clientPolls.computeIfAbsent(label, ignore -> {
                Flow poll = new Flow(Flow.Kind.CLIENT_POLL, message.src(), txnId == null ? null : label, null, 1, null);
                flows.add(poll);
                return poll;
            });
        }
        else if (flow.txn == null && flow.kind != Flow.Kind.COORD && flow.kind != Flow.Kind.LOCAL_TIMEOUT)
        {
            String description = MessageTask.description(request);
            if (txnId != null && txnId.node.equals(message.src()) && ballot.equals(Ballot.ZERO))
            {
                // a transaction's original coordination, begun by a flow without a transaction (e.g. a sync point)
                String label = label(txnId);
                Id node = message.src();
                flow = coordinations.computeIfAbsent(label, ignore -> {
                    Flow coord = new Flow(Flow.Kind.COORD, node, label, role(node, txnId), 1, null);
                    flows.add(coord);
                    return coord;
                });
            }
            else if (description != null || (flow.kind == Flow.Kind.DIRECTOR && txnId == null))
            {
                // a topology change's step (or, from the director's change, e.g. a bootstrap's query)
                String detail = description != null ? description : kindOf(request);
                flow = topologyFlows.computeIfAbsent(detail, d -> {
                    Flow topology = new Flow(Flow.Kind.TOPOLOGY, null, null, null, 0, d);
                    flows.add(topology);
                    return topology;
                });
            }
        }

        if (flow.kind == Flow.Kind.COORD && flow.txn == null && txnId != null)
        {
            // the coordinator has issued its TxnId (a transaction has one original coordinator, so its index is 1)
            flow.txn = label(txnId);
            ++labelEpoch;
            flow.role = flow.node == null ? null : role(flow.node, txnId);
            flow.index = 1;
        }

        String txn = txnId == null ? null : label(txnId);
        if (txn != null && txn.equals(flow.txn))
            txn = null;
        int ballotIndex = ballotIndex(txnId, ballot);
        if (ballotIndex > 0 && txn == null && flow.ballot == 0 && (flow.kind == Flow.Kind.HOME || flow.kind == Flow.Kind.WAITING || flow.kind == Flow.Kind.COORD))
        {
            // the flow is a recovery (or invalidation) of its transaction at this ballot; label it so
            flow.ballot = ballotIndex;
            flow.invalidates = request instanceof BeginInvalidation;
        }
        RoundId id = new RoundId(flow, txn, ballotIndex, kindOf(request));
        Round round = latest.get(id);
        if (round == null || round.sentAt != call)
        {
            round = new Round(flow, id.txn, id.ballot, id.kind, round == null ? 1 : round.occurrence + 1, call);
            latest.put(id, round);
            rounds.add(round);
            latestOfFlow.put(flow, round);
            String of = id.txn != null ? id.txn : flow.txn;
            if (of != null && DECISION_KINDS.contains(id.kind))
                decisionRounds.computeIfAbsent(of, ignore -> new ArrayList<>()).add(round);
        }
        round.sent.putIfAbsent(message.dst(), call);
        if (request instanceof accord.messages.Accept) round.acceptKind = String.valueOf(((accord.messages.Accept) request).kind);
        Round was = requests.put(new RequestKey(message.src(), message.requestId()), round);
        if (was != null && was != round)
        {
            roundByMessage.clear();
            ++remapEpoch;
        }
    }

    @Override
    public void onDeliver(InFlight message)
    {
        if (message.isFromClient())
            return;
        Round round = roundOf(message);
        if (round == null)
            return;
        if (message.isReply()) round.replyDelivered.putIfAbsent(message.src(), call);
        else round.delivered.putIfAbsent(message.dst(), call);
    }

    @Override
    public void onClientReply(Packet reply)
    {
        // (measurement) a submission's first reply to its client: its coordination's outcome (HeartBeat: it failed, e.g. preempted)
        Flow flow = submissions.get(reply.replyId);
        if (flow != null && flow.clientReply == null && reply.message instanceof accord.impl.list.ListResult)
        {
            flow.clientReply = ((accord.impl.list.ListResult) reply.message).status().name();
            flow.clientReplyAt = call;
        }
    }

    @Override
    public void onDrop(InFlight message)
    {
        Round round = roundOf(message);
        if (round == null)
            return;
        if (message.isReply()) round.replyDropped.putIfAbsent(message.src(), call);
        else if (decision != null && decision.verb == Choice.Verb.FAIL) round.failed.putIfAbsent(message.dst(), call);
        else round.dropped.putIfAbsent(message.dst(), call);
    }

    /*
     * Reporting
     */

    /**
     * Print the run's decisions, classified, and its rounds
     */
    public void dump(PrintStream out)
    {
        out.println("# decisions: call verb key [category] (start flow)");
        for (DecisionRecord decision : decisions)
            out.println(decision);
        out.println("# rounds: key {recipients}");
        for (Round round : rounds)
        {
            out.println(round.sentAt + " " + round.key(Integer.MAX_VALUE) + " sent=" + round.sent + " delivered=" + round.delivered
                        + (round.dropped.isEmpty() ? "" : " dropped=" + round.dropped) + (round.failed.isEmpty() ? "" : " failed=" + round.failed)
                        + (round.replyDelivered.isEmpty() ? "" : " replies=" + round.replyDelivered)
                        + (round.timedOut.isEmpty() ? "" : " timedOut=" + round.timedOut));
        }
    }
}
