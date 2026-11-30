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

import javax.annotation.Nullable;

import accord.local.Node.Id;

/**
 * An actor making progress in a run (see plans/archive/REFACTOR_PLAN.md, "Vocabulary"): every message is attributed to the flow
 * whose event caused it to be sent ({@link Rounds}). A flow begins with a <em>start event</em> that no message
 * caused: a client's submission (the transaction's original coordinator), a progress log run (Home: e.g. a
 * recovery; Waiting: a fetch), a local timeout firing, a clock advance (timed work, e.g. a client's retry), or the
 * director itself acting (e.g. applying a topology change). Everything the flow's messages then cause belongs to it
 * too: a replica's reply to its request, and the coordinator's next round on receiving replies.
 *
 * A flow's label is stable across runs of the same configuration: its transaction's label (e.g. {@code T0}), its
 * kind, its index among the flows of that kind for the transaction (e.g. the second Home run), and the role of its
 * node (e.g. {@code coord}, the transaction's coordinator; {@code coord:T1}, another transaction's; or {@code n}).
 */
public final class Flow
{
    public enum Kind
    {
        /** the original coordinator, from the client's submission */
        COORD,
        /** a progress log Home run (e.g. a recovery or its first pass) */
        HOME,
        /** a progress log Waiting run (fetching the transaction's state) */
        WAITING,
        /** a client polling for its transaction's outcome */
        CLIENT_POLL,
        /** a local timeout firing */
        LOCAL_TIMEOUT,
        /** timed work run by advancing the clock */
        CLOCK,
        /** something the director did itself (e.g. applying a topology change) */
        DIRECTOR,
        /** a topology change's messages ({@code TopologyNotify}, {@code SyncComplete}, ...), when not caused by another flow */
        TOPOLOGY,
        /** messages sent before the classifier was attached, or otherwise unattributable */
        UNKNOWN
    }

    public final Kind kind;
    /** the node at which the flow began, if any */
    public final @Nullable Id node;
    /** for {@link Kind#COORD}, set once the coordinator issues its TxnId */
    @Nullable String txn;
    /** the role of {@link #node} relative to the flow's transaction */
    @Nullable String role;
    /** the index of this flow among those of its kind for its transaction (from 1) */
    int index;
    /** for flows without a transaction, a description (e.g. the class of a local timeout, or a topology step) */
    final @Nullable String detail;
    /**
     * if the flow coordinates its transaction at a recovery or invalidation ballot (k for the transaction's k-th such
     * ballot), it is labelled by it ({@code REC<k>} or {@code INV<k>}) rather than by the progress log run that began it
     */
    int ballot;
    boolean invalidates;
    /** (measurement) for a client's submission ({@link Kind#COORD}), the status of the first reply to the client, and its call */
    public @Nullable String clientReply;
    public long clientReplyAt = -1;

    Flow(Kind kind, @Nullable Id node, @Nullable String txn, @Nullable String role, int index, @Nullable String detail)
    {
        this.kind = kind;
        this.node = node;
        this.txn = txn;
        this.role = role;
        this.index = index;
        this.detail = detail;
    }

    public @Nullable String txn()
    {
        return txn;
    }

    public int index()
    {
        return index;
    }

    /** @return k if the flow coordinates at its transaction's k-th recovery or invalidation ballot, else 0 */
    public int ballot()
    {
        return ballot;
    }

    /**
     * @param maxIndex indices above this are reported as {@code maxIndex+} (so that e.g. thousands of Waiting polls
     *                 aggregate across runs into a few labels)
     */
    public String label(int maxIndex)
    {
        StringBuilder sb = new StringBuilder();
        if (txn != null) sb.append(txn).append('.');
        if (ballot > 0)
        {
            sb.append(invalidates ? "INV" : "REC").append(ballot);
            if (role != null) sb.append('@').append(role);
            return sb.toString();
        }
        sb.append(kind);
        if (detail != null) sb.append('(').append(detail).append(')');
        if (index > 1 || (index > 0 && kind != Kind.COORD))
            sb.append('#').append(index > maxIndex ? maxIndex + "+" : Integer.toString(index));
        if (role != null) sb.append('@').append(role);
        return sb.toString();
    }

    @Override
    public String toString()
    {
        return label(Integer.MAX_VALUE);
    }
}
