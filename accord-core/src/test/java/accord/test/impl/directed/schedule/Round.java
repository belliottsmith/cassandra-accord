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

import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import accord.local.Node.Id;

/**
 * One broadcast of a {@link Flow}: the requests of one kind (e.g. PreAccept, or BeginRecovery at a given ballot) that
 * the flow sent while one decision was applied, together with what became of each request and its reply
 * (see plans/archive/REFACTOR_PLAN.md, "Vocabulary"). The same kind sent by the same flow at a later decision is a later
 * {@link #occurrence} (e.g. a retry, or a poll).
 */
public final class Round
{
    public final Flow flow;
    /** the label of the transaction the requests concern, if not the flow's (e.g. a recovery awaiting another transaction) */
    public final @Nullable String txn;
    /** 0 for requests at the original coordinator's ballot (or without a ballot), else k for the k-th recovery or invalidation ballot of the transaction */
    public final int ballot;
    /** the kind of request (its message type, e.g. {@code PRE_ACCEPT}, or a topology step, e.g. {@code TopologyNotify}) */
    public final String kind;
    /** {@link Levels.RoundKind#of} of {@link #kind} (cached: the engine asks it per message per decision) */
    public final Levels.RoundKind roundKind;
    /** the index of this round among the flow's rounds of the same transaction, ballot and kind (from 1) */
    public final int occurrence;
    /** the call at which the round was (first) sent */
    public final long sentAt;

    /** per recipient, the call at which the request was sent, delivered, dropped or failed */
    public final Map<Id, Long> sent = new LinkedHashMap<>(), delivered = new LinkedHashMap<>(), dropped = new LinkedHashMap<>(), failed = new LinkedHashMap<>();
    /** per recipient, the call at which its (first) reply was sent, delivered or dropped */
    public final Map<Id, Long> replied = new LinkedHashMap<>(), replyDelivered = new LinkedHashMap<>(), replyDropped = new LinkedHashMap<>();
    /** (measurement) per PreAccept voter, whether its PreAcceptOk voted the fast path (witnessedAt equal to the TxnId) */
    public final Map<Id, Boolean> fastVote = new LinkedHashMap<>();
    /** (measurement) per PreAccept voter, whether its PreAcceptOk was a rejection (witnessedAt REJECTED: a REJECT vote gene, or expired by the clock) */
    public final Map<Id, Boolean> rejectedVote = new LinkedHashMap<>();
    /** (measurement) per recipient, the class of its (first) reply if not the round's usual success (e.g. PreAcceptNack) */
    public final Map<Id, String> replyKind = new LinkedHashMap<>();
    /** (measurement) an Accept round's kind (SLOW or MEDIUM), else null */
    public @Nullable String acceptKind;
    /**
     * (measurement) the levels engine's enactment of the round, in order: its cut ({@code cut <level> head <role>},
     * or {@code cut suspect}), its reply level, each late recipient's fate ({@code late <node> <fate>}), its delivery
     * sequence under Late#SEQUENCE ({@code seq <segments>}) and each segment as it fires ({@code seg ...}); read by
     * diagnosis tools (e.g. RarePanel), never by the director
     */
    public final java.util.List<String> notes = new java.util.ArrayList<>();
    /** per recipient, the call at which the sender timed out awaiting its reply, or marked it slow */
    public final Map<Id, Long> timedOut = new LinkedHashMap<>(), slow = new LinkedHashMap<>();

    Round(Flow flow, @Nullable String txn, int ballot, String kind, int occurrence, long sentAt)
    {
        this.flow = flow;
        this.txn = txn;
        this.ballot = ballot;
        this.kind = kind;
        this.roundKind = Levels.RoundKind.of(kind);
        this.occurrence = occurrence;
        this.sentAt = sentAt;
    }

    /**
     * @return the key of the round's requests, stable across runs of the same configuration
     * @param maxIndex flow indices and occurrences above this are aggregated (see {@link Flow#label})
     */
    public String key(int maxIndex)
    {
        StringBuilder sb = new StringBuilder(flow.label(maxIndex)).append(':');
        if (txn != null) sb.append(txn).append(':');
        if (ballot > 0 && (ballot != flow.ballot || txn != null)) sb.append('b').append(ballot).append(':');
        sb.append(kind);
        if (occurrence > 1) sb.append('#').append(occurrence > maxIndex ? maxIndex + "+" : Integer.toString(occurrence));
        return sb.toString();
    }

    /**
     * @return the round's kind within its flow, without its occurrence: its kind, prefixed by the transaction it
     *         concerns if not the flow's, and by its ballot if not the flow's (e.g. {@code CHECK_STATUS},
     *         {@code T1:APPLY}, {@code b2:BEGIN_RECOVER})
     */
    public String kindKey()
    {
        StringBuilder sb = new StringBuilder();
        if (txn != null) sb.append(txn).append(':');
        if (ballot > 0 && (ballot != flow.ballot || txn != null)) sb.append('b').append(ballot).append(':');
        return sb.append(kind).toString();
    }

    /**
     * @return the call of the first delivery of a request, or -1 if none was delivered
     */
    public long firstDelivered()
    {
        long first = -1;
        for (long at : delivered.values())
            if (first < 0 || at < first) first = at;
        return first;
    }

    public long lastDelivered()
    {
        long last = -1;
        for (long at : delivered.values())
            last = Math.max(last, at);
        return last;
    }

    @Override
    public String toString()
    {
        return key(Integer.MAX_VALUE) + "{sent=" + sent.keySet() + ",delivered=" + delivered.keySet()
               + (dropped.isEmpty() ? "" : ",dropped=" + dropped.keySet()) + (failed.isEmpty() ? "" : ",failed=" + failed.keySet()) + '}';
    }
}
