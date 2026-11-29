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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import accord.api.AsyncExecutor;
import accord.api.MessageSink.ReplySink;
import accord.impl.basic.Packet;
import accord.impl.basic.SimulatedFault;
import accord.impl.list.ListRequest;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Callback;
import accord.messages.Message;
import accord.messages.Reply;
import accord.messages.ReplyContext;
import accord.messages.Request;
import accord.primitives.TxnId;
import accord.utils.Invariants;
import accord.utils.async.Cancellable;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * A network in which nothing happens unless a {@link DirectedSimulation.Director} chooses it: every message is held as an
 * {@link InFlight} {@link Choice} until it is delivered, dropped or failed; and every callback awaiting a reply
 * is held as an {@link AwaitingReply} {@link Choice} that may be timed out or marked slow at any point.
 *
 * Links are unordered: any in-flight message may be delivered at any time.
 */
public class DirectedNetwork
{
    public interface Listener
    {
        default void onSend(InFlight message) {}
        default void onDeliver(InFlight message) {}
        default void onDrop(InFlight message) {}
        /** a request failed: its sender is told at once (after {@link #onDrop}, which is also notified) */
        default void onFail(InFlight message) {}
        default void onClientReply(Packet reply) {}
    }

    private static final Choice.Verb[] DELIVER_ONLY = { Choice.Verb.DELIVER };
    private static final Choice.Verb[] DELIVER_OR_DROP = { Choice.Verb.DELIVER, Choice.Verb.DROP };
    private static final Choice.Verb[] DELIVER_DROP_OR_FAIL = { Choice.Verb.DELIVER, Choice.Verb.DROP, Choice.Verb.FAIL };
    private static final Choice.Verb[] TIMEOUT_OR_SLOW = { Choice.Verb.TIMEOUT, Choice.Verb.SLOW };
    private static final Choice.Verb[] TIMEOUT_ONLY = { Choice.Verb.TIMEOUT };

    /**
     * Replicas register their own timeouts based on the expiry of the message, but in a directed simulation
     * these are themselves {@link DirectedTimeouts.LocalTimeout} choices, so we simply provide a distant expiry.
     */
    private static final long EXPIRES_AFTER_MILLIS = TimeUnit.HOURS.toMillis(1);

    public class InFlight extends Choice
    {
        public final Packet packet;
        public final long messageId;
        final @Nullable AwaitingReply awaiting;

        InFlight(long seq, Packet packet, long messageId, @Nullable AwaitingReply awaiting)
        {
            super(seq);
            this.packet = packet;
            this.messageId = messageId;
            this.awaiting = awaiting;
        }

        public Id src() { return packet.src; }
        public Id dst() { return packet.dst; }
        public Message message() { return packet.message; }
        public boolean isReply() { return packet.message instanceof Reply; }
        public boolean isFromClient() { return packet.src.id < 0; }

        /** for a reply, the id of the request being replied to; for a request, the id of the request */
        public long requestId() { return messageId; }
        public @Nullable AwaitingReply awaiting() { return awaiting; }

        @Override public Kind kind() { return Kind.MESSAGE; }
        @Override public Id node() { return packet.dst; }

        @Override
        public @Nullable TxnId txnId()
        {
            if (packet.message instanceof Request)
                return ((Request) packet.message).primaryTxnId();
            return null;
        }

        @Override
        public Verb[] verbs()
        {
            if (isFromClient()) return DELIVER_ONLY;
            if (awaiting != null) return DELIVER_DROP_OR_FAIL;
            return DELIVER_OR_DROP;
        }

        @Override
        void apply(Verb verb)
        {
            Invariants.require(inFlight.remove(this), "%s is no longer in flight", this);
            switch (verb)
            {
                default: throw new IllegalArgumentException("Unsupported verb " + verb + " for " + this);
                case DELIVER:
                    for (Listener listener : listeners) listener.onDeliver(this);
                    deliver(this);
                    break;
                case DROP:
                    for (Listener listener : listeners) listener.onDrop(this);
                    break;
                case FAIL:
                    for (Listener listener : listeners) listener.onDrop(this);
                    for (Listener listener : listeners) listener.onFail(this);
                    Invariants.require(awaiting != null);
                    awaiting.fail(new SimulatedFault("Simulation Failure; src=" + src() + ", to=" + dst() + ", id=" + messageId + ", message=" + message()));
                    break;
            }
        }

        @Override
        public String describe()
        {
            return (isReply() ? "Reply{" : "Request{") + src() + "->" + dst() + ':' + messageId + ':' + message()
                   + (awaiting == null ? "" : ", callback=" + callbackName(awaiting.callback, false)) + '}';
        }
    }

    public class AwaitingReply extends Choice
    {
        final Id self, to;
        final long messageId;
        final Callback<?> callback;
        final @Nullable TxnId txnId;
        boolean isSlow;

        AwaitingReply(long seq, Id self, Id to, long messageId, Callback<?> callback, @Nullable TxnId txnId)
        {
            super(seq);
            this.self = self;
            this.to = to;
            this.messageId = messageId;
            this.callback = callback;
            this.txnId = txnId;
        }

        public Id to() { return to; }
        public long messageId() { return messageId; }
        public Callback<?> callback() { return callback; }
        public boolean isSlow() { return isSlow; }

        /**
         * @return true if this is a client polling for the outcome of its transaction; such polls are outside the
         *         protocol, so directors generally leave them alone
         */
        public boolean isClientPoll()
        {
            return ListRequest.isCheckOnResult(callback);
        }

        @Override public Kind kind() { return Kind.AWAITING_REPLY; }
        @Override public Id node() { return self; }
        @Override public @Nullable TxnId txnId() { return txnId; }
        @Override public Verb[] verbs() { return isSlow ? TIMEOUT_ONLY : TIMEOUT_OR_SLOW; }

        @Override
        void apply(Verb verb)
        {
            switch (verb)
            {
                default: throw new IllegalArgumentException("Unsupported verb " + verb + " for " + this);
                case TIMEOUT:
                    fail(null);
                    break;
                case SLOW:
                    Invariants.require(!isSlow);
                    isSlow = true;
                    callback.onSlow(to);
                    break;
            }
        }

        void fail(@Nullable Throwable failure)
        {
            if (remove())
                callback.onFailure(to, failure);
        }

        boolean remove()
        {
            DirectedMessageSink sink = sinks.get(self);
            if (sink.callbacks.remove(messageId) != this)
                return false;
            Invariants.require(awaitingReplies.remove(this));
            return true;
        }

        @Override
        public String describe()
        {
            return "Awaiting{" + self + "<-" + to + ':' + messageId + (isSlow ? ",slow" : "") + ':' + callbackName(callback, true) + '}';
        }
    }

    public class DirectedMessageSink implements ReplySink
    {
        final Id self;
        final Map<Long, AwaitingReply> callbacks = new HashMap<>();
        long nextMessageId = 0;

        DirectedMessageSink(Id self)
        {
            this.self = self;
        }

        @Override
        public void send(Id to, Request send)
        {
            Invariants.require(!to.equals(self));
            enqueue(self, to, nextMessageId++, send, null);
        }

        @Override
        public Cancellable send(Id to, Request send, int attempt, @Nonnull AsyncExecutor executor, Callback callback)
        {
            Invariants.require(!to.equals(self));
            long messageId = nextMessageId++;
            AwaitingReply awaiting = new AwaitingReply(awaitingReplies.nextSeq(), self, to, messageId, callback, send.primaryTxnId());
            callbacks.put(messageId, awaiting);
            awaitingReplies.add(awaiting);
            enqueue(self, to, messageId, send, awaiting);
            return awaiting::remove;
        }

        @Override
        public void reply(Id replyTo, ReplyContext replyContext, Reply reply, Throwable failure)
        {
            if (reply == null)
            {
                Invariants.require(failure != null, "Both reply and failure are null");
                reply = new Reply.FailureReply(failure);
            }
            enqueue(self, replyTo, Packet.getMessageId(replyContext), reply, null);
        }
    }

    final DirectedSimulation.Registry<InFlight> inFlight;
    final DirectedSimulation.Registry<AwaitingReply> awaitingReplies;
    final Map<Id, DirectedMessageSink> sinks = new HashMap<>();
    final Function<Id, Node> lookup;
    final Consumer<Packet> clientResponseSink;
    final Consumer<Message> stats;
    final List<Listener> listeners = new ArrayList<>();

    public DirectedNetwork(DirectedSimulation.Registry.Sequence sequence, Function<Id, Node> lookup, Consumer<Packet> clientResponseSink, Consumer<Message> stats)
    {
        this.inFlight = new DirectedSimulation.Registry<>(sequence);
        this.awaitingReplies = new DirectedSimulation.Registry<>(sequence);
        this.lookup = lookup;
        this.clientResponseSink = clientResponseSink;
        this.stats = stats;
    }

    /**
     * Notify {@code listener} of every message event (listeners are notified in the order they are added)
     */
    public void addListener(Listener listener)
    {
        listeners.add(listener);
    }

    /**
     * @return true if {@code node} still awaits a reply to its request {@code messageId} (i.e. it has neither been
     *         answered, nor timed out or failed), so that a reply delivered now reaches its callback
     */
    public boolean isAwaiting(Id node, long messageId)
    {
        DirectedMessageSink sink = sinks.get(node);
        return sink != null && sink.callbacks.containsKey(messageId);
    }

    public DirectedMessageSink create(Id self)
    {
        DirectedMessageSink sink = new DirectedMessageSink(self);
        Invariants.require(null == sinks.put(self, sink));
        return sink;
    }

    /**
     * Accept a request from a client (that is not itself simulated), to be delivered at the director's discretion
     */
    public void submit(Packet fromClient)
    {
        Invariants.require(fromClient.src.id < 0 && !(fromClient.message instanceof Reply));
        stats.accept(fromClient.message);
        add(new InFlight(inFlight.nextSeq(), fromClient, fromClient.requestId, null));
    }

    private void enqueue(Id from, Id to, long messageId, Message message, @Nullable AwaitingReply awaiting)
    {
        stats.accept(message);
        Node dst = lookup.apply(to);
        if (dst == null)
        {
            // replies to clients are delivered immediately; clients are outside of the simulation
            Invariants.require(message instanceof Reply);
            Packet packet = new Packet(from, to, Long.MAX_VALUE, messageId, (Reply) message);
            clientResponseSink.accept(packet);
            for (Listener listener : listeners) listener.onClientReply(packet);
            return;
        }

        long expiresAtLocalMillis = dst.time().elapsed(MILLISECONDS) + EXPIRES_AFTER_MILLIS;
        Packet packet = message instanceof Reply ? new Packet(from, to, expiresAtLocalMillis, messageId, (Reply) message)
                                                 : new Packet(from, to, expiresAtLocalMillis, messageId, (Request) message);
        add(new InFlight(inFlight.nextSeq(), packet, messageId, awaiting));
    }

    /**
     * Reply to a client directly, from {@code from} (e.g. a replica that knows the transaction's outcome), outside any
     * request the client made of it; replies to clients are delivered at once
     */
    public void replyToClient(Id from, Id client, long requestId, Reply reply)
    {
        Invariants.require(client.id < 0);
        enqueue(from, client, requestId, reply, null);
    }

    private void add(InFlight message)
    {
        inFlight.add(message);
        for (Listener listener : listeners) listener.onSend(message);
    }

    private void deliver(InFlight deliver)
    {
        Packet packet = deliver.packet;
        Node on = lookup.apply(packet.dst);
        if (packet.message instanceof Reply)
        {
            Reply reply = (Reply) packet.message;
            DirectedMessageSink sink = sinks.get(packet.dst);
            AwaitingReply awaiting = sink.callbacks.get(packet.replyId);
            if (awaiting == null)
                return;

            if (reply.isFinal())
                awaiting.remove();

            Callback callback = awaiting.callback;
            if (reply instanceof Reply.FailureReply) callback.onFailure(packet.src, ((Reply.FailureReply) reply).failure);
            else callback.onSuccess(packet.src, reply);
        }
        else
        {
            on.receive((Request) packet.message, packet.src, packet);
        }
    }

    public Iterable<InFlight> inFlight()
    {
        return inFlight;
    }

    public Iterable<AwaitingReply> awaitingReplies()
    {
        return awaitingReplies;
    }

    /**
     * Describe a callback by its class, omitting the (non-deterministic) suffix of a lambda's class name, so that
     * descriptions of decisions are reproducible
     */
    private static String callbackName(Callback<?> callback, boolean simple)
    {
        String name = simple ? callback.getClass().getSimpleName() : callback.getClass().getName();
        int lambda = name.indexOf("$$Lambda");
        return lambda < 0 ? name : name.substring(0, lambda + "$$Lambda".length());
    }

    /**
     * @return true if {@code awaiting} is non-null and a client poll (see {@link AwaitingReply#isClientPoll})
     */
    public static boolean isClientPoll(@Nullable AwaitingReply awaiting)
    {
        return awaiting != null && awaiting.isClientPoll();
    }

    /**
     * @return the original request for a reply, if the reply is in flight to a callback that is still registered
     */
    public @Nullable AwaitingReply awaitingFor(InFlight reply)
    {
        Invariants.require(reply.isReply());
        DirectedMessageSink sink = sinks.get(reply.dst());
        return sink == null ? null : sink.callbacks.get(reply.packet.replyId);
    }
}
