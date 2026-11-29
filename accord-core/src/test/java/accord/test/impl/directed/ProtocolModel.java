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

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import accord.local.Node.Id;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginInvalidation;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.MessageType;
import accord.messages.PreAccept;
import accord.messages.Reply;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.Participants;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.Shard;

/**
 * A model of protocol state, maintained only by inspecting messages as they pass through a {@link DirectedNetwork}.
 * This is deliberately independent of the implementation's own coordination state, so that it may be used to steer
 * the simulation towards particular protocol states, and in future to validate them.
 *
 * State is tracked per (TxnId, Ballot, Phase): which replicas a phase's request was sent to, delivered to, or dropped
 * for, and which replied with success or failure (and for PreAccept, which voted for the fast path).
 *
 * Note that messages a node sends to itself are processed locally, without passing through the network,
 * so they are not observed here.
 */
public class ProtocolModel implements DirectedNetwork.Listener
{
    public enum Phase
    {
        PRE_ACCEPT, ACCEPT, NOT_ACCEPT, COMMIT, COMMIT_INVALIDATE, READ, APPLY, BEGIN_RECOVERY, BEGIN_INVALIDATION, OTHER;

        public static Phase of(Message message)
        {
            MessageType type = message.type();
            if (!(type instanceof MessageType.StandardMessage))
                return OTHER;

            switch ((MessageType.StandardMessage) type)
            {
                default: return OTHER;
                case PRE_ACCEPT_REQ: return PRE_ACCEPT;
                case ACCEPT_REQ: return ACCEPT;
                case NOT_ACCEPT_REQ: return NOT_ACCEPT;
                case COMMIT_REQ: return COMMIT;
                case COMMIT_INVALIDATE_REQ: return COMMIT_INVALIDATE;
                case READ_REQ: case STABLE_THEN_READ_REQ: return READ;
                case APPLY_REQ: case APPLY_THEN_WAIT_UNTIL_APPLIED_REQ: return APPLY;
                case BEGIN_RECOVER_REQ: return BEGIN_RECOVERY;
                case BEGIN_INVALIDATE_REQ: return BEGIN_INVALIDATION;
            }
        }
    }

    /**
     * The messages of one phase of one transaction at one ballot, as observed by the network:
     *  - {@link #sent}, {@link #delivered} and {@link #dropped} are the replicas the phase's requests were sent to, and
     *    of these those that were delivered, and those that were dropped or failed (a request is delivered, dropped or
     *    failed at most once, but a phase may resend a request, so a replica may be both delivered and dropped);
     *  - {@link #ok} and {@link #failed} are the replicas whose replies were delivered, by whether they were ok; a
     *    replica replies only once delivered, so these are subsets of {@link #delivered}.
     * The phase's coordinator processes its own request locally, so it appears in none of these (see {@link #coordinator}).
     */
    public static class PhaseState
    {
        public final TxnId txnId;
        public final Ballot ballot;
        public final Phase phase;
        public final TreeSet<Id> sent = new TreeSet<>(), delivered = new TreeSet<>(), dropped = new TreeSet<>();
        public final TreeSet<Id> ok = new TreeSet<>(), failed = new TreeSet<>();
        /** for PreAccept only, those replicas that voted for the fast path (i.e. witnessedAt == txnId) */
        public final TreeSet<Id> fastVotes = new TreeSet<>();
        /**
         * As ok and fastVotes, but for replies that were sent (whether or not they were delivered): i.e. the votes
         * replicas have cast, which determine what may have been chosen (e.g. if a coordinator is stopped)
         */
        public final TreeSet<Id> sentOk = new TreeSet<>(), sentFastVotes = new TreeSet<>();
        /** for Accept only, the executeAt proposed */
        public @Nullable Timestamp executeAt;
        /**
         * for NotAccept only, the participants whose invalidation is proposed (a recovery or invalidation proposes it for
         * a single key, so it is chosen by a quorum of that key's shard alone)
         */
        public @Nullable Participants<?> scope;

        PhaseState(TxnId txnId, Ballot ballot, Phase phase)
        {
            this.txnId = txnId;
            this.ballot = ballot;
            this.phase = phase;
        }

        /**
         * @return true if the request to {@code id} has not been delivered or dropped, and {@code id} has not replied
         *         with a failure (which it may do only once delivered)
         */
        public boolean isUndelivered(Id id)
        {
            return !delivered.contains(id) && !failed.contains(id) && !dropped.contains(id);
        }

        /**
         * @return true if {@code id} has not replied (successfully or otherwise), and its request has not been dropped
         */
        public boolean isUnanswered(Id id)
        {
            return !ok.contains(id) && !failed.contains(id) && !dropped.contains(id);
        }

        /**
         * @return true if the request has been delivered to {@code id}, which has not replied with a failure (and the
         *         request has not also been dropped)
         */
        public boolean isDeliveredWithoutFailure(Id id)
        {
            return delivered.contains(id) && !failed.contains(id) && !dropped.contains(id);
        }

        /**
         * @return the phase's coordinator: the original coordinator at ballot zero, else the recovery coordinator
         */
        public Id coordinator()
        {
            return ballot.equals(Ballot.ZERO) ? txnId.node : ballot.node;
        }

        /**
         * @return true if every request sent has been delivered or dropped (none remain in flight)
         */
        public boolean isResolved()
        {
            for (Id id : sent)
            {
                if (!delivered.contains(id) && !dropped.contains(id))
                    return false;
            }
            return true;
        }

        /**
         * @return true if every request sent has been dropped
         */
        public boolean isAllDropped()
        {
            return dropped.containsAll(sent);
        }

        /**
         * @return the number of replicas to which a request has been delivered that have yet to reply
         */
        public int awaitingReplies()
        {
            int count = 0;
            for (Id id : delivered)
            {
                if (!ok.contains(id) && !failed.contains(id))
                    ++count;
            }
            return count;
        }

        /**
         * @return the number of replicas of {@code shard} the phase has reached without failure: its coordinator (which
         *         processes its own request locally) if a replica, and those it has been delivered to that have not
         *         replied with a failure (whether or not they have yet replied)
         */
        public int reached(Shard shard)
        {
            int count = shard.contains(coordinator()) ? 1 : 0;
            for (Id id : delivered)
            {
                if (shard.contains(id) && isDeliveredWithoutFailure(id))
                    ++count;
            }
            return count;
        }

        @Override
        public String toString()
        {
            return phase + "@" + ballot + "{sent=" + sent + ",delivered=" + delivered + ",dropped=" + dropped + ",ok=" + ok + ",failed=" + failed
                   + (phase == Phase.PRE_ACCEPT ? ",fast=" + fastVotes : "") + '}';
        }
    }

    public static class TxnState
    {
        public final TxnId txnId;
        final TreeMap<Ballot, EnumMap<Phase, PhaseState>> ballots = new TreeMap<>();
        /** the transaction's full route, once a request carrying it (PreAccept or BeginRecovery) has been sent */
        public @Nullable FullRoute<?> route;

        TxnState(TxnId txnId)
        {
            this.txnId = txnId;
        }

        public @Nullable PhaseState get(Ballot ballot, Phase phase)
        {
            EnumMap<Phase, PhaseState> phases = ballots.get(ballot);
            return phases == null ? null : phases.get(phase);
        }

        PhaseState ensure(Ballot ballot, Phase phase)
        {
            return ballots.computeIfAbsent(ballot, ignore -> new EnumMap<>(Phase.class))
                          .computeIfAbsent(phase, p -> new PhaseState(txnId, ballot, p));
        }

        public NavigableSet<Ballot> ballots()
        {
            return ballots.navigableKeySet();
        }

        /**
         * @return the number of distinct recovery (i.e. non-zero) ballots observed
         */
        public int recoveryBallots()
        {
            return ballots.size() - (ballots.containsKey(Ballot.ZERO) ? 1 : 0);
        }

        /**
         * @return true if a request for the phase has been sent at the original coordinator's ballot
         */
        public boolean hasSentOriginal(Phase phase)
        {
            PhaseState state = get(Ballot.ZERO, phase);
            return state != null && !state.sent.isEmpty();
        }

        /**
         * @return true if a request for any of the given phases has been sent at any recovery (i.e. non-zero) ballot
         */
        public boolean hasSentRecovery(Phase ... phases)
        {
            for (Map.Entry<Ballot, EnumMap<Phase, PhaseState>> e : ballots.entrySet())
            {
                if (e.getKey().equals(Ballot.ZERO) || e.getValue().containsKey(Phase.BEGIN_INVALIDATION))
                    continue;
                for (Phase phase : phases)
                {
                    PhaseState state = e.getValue().get(phase);
                    if (state != null && !state.sent.isEmpty())
                        return true;
                }
            }
            return false;
        }

        /**
         * @return true if some recovery has decided its outcome, i.e. sent its Accept, NotAccept, Commit or
         *         CommitInvalidate round (see {@link Plan.GateEvent#RECOVERY_DECIDED})
         */
        public boolean hasRecoveryDecided()
        {
            return hasSentRecovery(Phase.ACCEPT, Phase.NOT_ACCEPT, Phase.COMMIT, Phase.COMMIT_INVALIDATE);
        }

        /**
         * @return true if some recovery has sent BeginRecovery (see {@link Plan.GateEvent#RECOVERY_BEGUN})
         */
        public boolean hasRecoveryBegun()
        {
            return hasSentRecovery(Phase.BEGIN_RECOVERY);
        }

        /**
         * @return the number of distinct recovery ballots that have decided an outcome, i.e. sent their Accept,
         *         NotAccept, Commit or CommitInvalidate round (see {@link Plan.GateEvent#RECOVERY_REDECIDED})
         */
        public int recoveryBallotsDecided()
        {
            int count = 0;
            for (Map.Entry<Ballot, EnumMap<Phase, PhaseState>> e : ballots.entrySet())
            {
                if (e.getKey().equals(Ballot.ZERO))
                    continue;
                for (Phase phase : new Phase[]{ Phase.ACCEPT, Phase.NOT_ACCEPT, Phase.COMMIT, Phase.COMMIT_INVALIDATE })
                {
                    PhaseState state = e.getValue().get(phase);
                    if (state != null && !state.sent.isEmpty()) { ++count; break; }
                }
            }
            return count;
        }

        /**
         * @return true if some recovery has sent any round after BeginRecovery (including Read and Apply)
         */
        public boolean hasRecoveryPassedBegin()
        {
            return hasSentRecovery(Phase.ACCEPT, Phase.NOT_ACCEPT, Phase.COMMIT, Phase.READ, Phase.APPLY, Phase.COMMIT_INVALIDATE);
        }

        public boolean hasSentInvalidation(Phase ... phases)
        {
            for (Map.Entry<Ballot, EnumMap<Phase, PhaseState>> e : ballots.entrySet())
            {
                if (e.getKey().equals(Ballot.ZERO) || !e.getValue().containsKey(Phase.BEGIN_INVALIDATION))
                    continue;
                for (Phase phase : phases)
                {
                    PhaseState state = e.getValue().get(phase);
                    if (state != null && !state.sent.isEmpty())
                        return true;
                }
            }
            return false;
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder();
            sb.append(txnId).append(':');
            ballots.values().forEach(phases -> phases.values().forEach(state -> sb.append(' ').append(state)));
            return sb.toString();
        }
    }

    static final class RequestKey
    {
        final Id from;
        final long messageId;

        RequestKey(Id from, long messageId)
        {
            this.from = from;
            this.messageId = messageId;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof RequestKey)) return false;
            RequestKey that = (RequestKey) o;
            return messageId == that.messageId && from.equals(that.from);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(from, messageId);
        }
    }

    final Map<TxnId, TxnState> txns = new HashMap<>();
    final Map<RequestKey, PhaseState> requests = new HashMap<>();

    public @Nullable TxnState get(TxnId txnId)
    {
        return txns.get(txnId);
    }

    /**
     * @return the phase state the message relates to (for a reply, that of the request it replies to), if any
     */
    public @Nullable PhaseState stateOf(DirectedNetwork.InFlight message)
    {
        if (message.isReply()) return requests.get(new RequestKey(message.dst(), message.requestId()));
        else return requests.get(new RequestKey(message.src(), message.requestId()));
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient())
            return;

        if (message.isReply())
        {
            PhaseState state = requests.get(new RequestKey(message.dst(), message.requestId()));
            if (state == null || !(message.message() instanceof Reply))
                return;
            Reply reply = (Reply) message.message();
            if (isOk(reply))
            {
                state.sentOk.add(message.src());
                if (isFastVote(state, reply))
                    state.sentFastVotes.add(message.src());
            }
            return;
        }

        Request request = (Request) message.message();
        TxnId txnId = request.primaryTxnId();
        if (txnId == null)
            return;

        Phase phase = Phase.of(request);
        TxnState txn = txns.computeIfAbsent(txnId, TxnState::new);
        if (txn.route == null) txn.route = route(request);
        PhaseState state = txn.ensure(ballot(request), phase);
        state.sent.add(message.dst());
        if (request instanceof Accept) state.executeAt = ((Accept) request).executeAt;
        if (request instanceof Accept.NotAccept) state.scope = merge(state.scope, ((Accept.NotAccept) request).scope());
        requests.put(new RequestKey(message.src(), message.requestId()), state);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static Participants<?> merge(@Nullable Participants<?> a, Participants<?> b)
    {
        return a == null ? b : (Participants<?>) ((Participants) a).with((Participants) b);
    }

    @Override
    public void onDeliver(DirectedNetwork.InFlight message)
    {
        PhaseState state = stateOf(message);
        if (state == null)
            return;

        if (!message.isReply())
        {
            state.delivered.add(message.dst());
            return;
        }

        Reply reply = (Reply) message.message();
        if (isOk(reply))
        {
            state.ok.add(message.src());
            if (isFastVote(state, reply))
                state.fastVotes.add(message.src());
        }
        else
        {
            state.failed.add(message.src());
        }
    }

    @Override
    public void onDrop(DirectedNetwork.InFlight message)
    {
        PhaseState state = stateOf(message);
        if (state != null && !message.isReply())
            state.dropped.add(message.dst());
    }

    private static boolean isFastVote(PhaseState state, Reply reply)
    {
        return reply instanceof PreAccept.PreAcceptOk && ((PreAccept.PreAcceptOk) reply).witnessedAt.equals(state.txnId);
    }

    private static boolean isOk(Reply reply)
    {
        if (reply instanceof Reply.FailureReply) return false;
        if (reply instanceof PreAccept.PreAcceptReply) return ((PreAccept.PreAcceptReply) reply).isOk();
        if (reply instanceof Accept.AcceptReply) return ((Accept.AcceptReply) reply).isOk();
        if (reply instanceof BeginRecovery.RecoverReply) return reply instanceof BeginRecovery.RecoverOk;
        return true;
    }

    private static @Nullable FullRoute<?> route(Request request)
    {
        if (request instanceof PreAccept) return ((PreAccept) request).route;
        if (request instanceof BeginRecovery) return ((BeginRecovery) request).route;
        return null;
    }

    private static Ballot ballot(Request request)
    {
        if (request instanceof Accept) return ((Accept) request).ballot;
        if (request instanceof Accept.NotAccept) return ((Accept.NotAccept) request).ballot;
        if (request instanceof Commit) return ((Commit) request).ballot;
        if (request instanceof Apply) return ((Apply) request).ballot;
        if (request instanceof BeginRecovery) return ((BeginRecovery) request).ballot;
        if (request instanceof BeginInvalidation) return ((BeginInvalidation) request).ballot;
        return Ballot.ZERO;
    }
}
