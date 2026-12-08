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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import accord.api.Data;
import accord.local.Node.Id;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.ReadData;
import accord.messages.ReadData.ReadOk;
import accord.messages.Request;
import accord.messages.StableThenRead;
import accord.primitives.Keys;
import accord.primitives.PartialTxn;
import accord.primitives.Participants;
import accord.primitives.Ranges;
import accord.primitives.Seekables;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.topology.Topology;

import static accord.primitives.Routables.Slice.Minimal;

/**
 * Report-only counters (Track BC, Request 29; under {@code -conformance} only, never a rule): the precondition of the
 * StableThenRead empty-slice read ({@code bench/BC-tdsord/DIAGNOSIS.md}). A read request ({@link ReadData}) to replica
 * n that carries a txn slice whose read keys omit keys of the transaction's read that n executes (those in the
 * request's scope that n owns at executeAt's epoch), and then n's {@link ReadOk} lacking such a key (not reported as
 * unavailable). The transaction's read keys are the union of the slices of it the oracle has seen in any request
 * (PreAccept, BeginRecovery, Commit, ReadData), so they may be under-counted, never over-counted. Observations:
 * <ul>
 *   <li>{@code read:<kind>[:cross-epoch][:by-other]} (denominators): every read request by kind, marked if its
 *       executeAt is in a later epoch than its TxnId and if a node other than the TxnId's coordinator sent it (a
 *       recovery, or a backlog execution: a StableFastPath read by another node);</li>
 *   <li>{@code read-slice} (denominator): a read request carrying a txn slice of a key transaction; and
 *       {@code read-slice:<kind>} by request kind (e.g. {@code StableThenRead(StableFastPath)}, whose slice is of the
 *       replica's newly owned ranges only);</li>
 *   <li>{@code read-slice-omits-executed-read-key}: the precondition, legitimate message content on its own (a
 *       slice of newly owned ranges, for instance);</li>
 *   <li>{@code read-slice-omits-executed-read-key-then-read-ok-lacks-it}: the harm, n replied ReadOk without a key
 *       the slice omitted;</li>
 *   <li>{@code read-ok-lacks-executed-read-key-otherwise}: the control, a ReadOk without an expected key where no
 *       slice omitted it (should be 0 if the expected set is sound).</li>
 * </ul>
 * Any of them can be made fatal ({@code -Daccord.directed.conformanceFatal=...}) to obtain a reproducer.
 */
class ReadSliceObserver
{
    static final String READ = "read:";
    static final String SLICE = "read-slice";
    static final String OMITS = "read-slice-omits-executed-read-key";
    static final String HARM = "read-slice-omits-executed-read-key-then-read-ok-lacks-it";
    static final String CONTROL = "read-ok-lacks-executed-read-key-otherwise";

    /** a read request awaiting its reply: the keys n should read, those its slice omitted (empty if none), and a description */
    private static final class Pending
    {
        final Keys expected, omitted;
        final String what;

        Pending(Keys expected, Keys omitted, String what)
        {
            this.expected = expected;
            this.omitted = omitted;
            this.what = what;
        }
    }

    final RecoveryConformance owner;
    /** per transaction, the union of the read keys of the slices seen */
    final Map<TxnId, Keys> readKeys = new HashMap<>();
    /** read requests by (coordinator, request id, replica) */
    final Map<List<Object>, Pending> pending = new HashMap<>();

    ReadSliceObserver(RecoveryConformance owner)
    {
        this.owner = owner;
    }

    /** a request sent from {@code from} to {@code to} with the given id (a local request: {@link #learn} and {@link #onLocal}) */
    void onRequestSent(Id from, Id to, long requestId, Request request)
    {
        learn(request);
        if (!(request instanceof ReadData))
            return;
        Pending p = examine(from, to, (ReadData) request);
        if (p != null)
            pending.put(List.of(from, requestId, to), p);
    }

    /** a reply sent by replica {@code from} to {@code to}, for {@code to}'s request {@code requestId} */
    void onReplySent(Id from, Id to, long requestId, Message reply)
    {
        Pending p = pending.remove(List.of(to, requestId, from));
        if (p != null)
            onReply(p, reply);
    }

    /** a local read request and its reply */
    void onLocal(Id node, Request request, Message reply)
    {
        if (!(request instanceof ReadData))
            return;
        Pending p = examine(node, node, (ReadData) request);
        if (p != null)
            onReply(p, reply);
    }

    /** learns a transaction's read keys from a request's txn slice */
    void learn(Request request)
    {
        TxnId txnId; PartialTxn txn;
        if (request instanceof PreAccept) { txnId = ((PreAccept) request).txnId; txn = ((PreAccept) request).partialTxn; }
        else if (request instanceof BeginRecovery) { txnId = ((BeginRecovery) request).txnId; txn = ((BeginRecovery) request).partialTxn; }
        else if (request instanceof Commit) { txnId = ((Commit) request).txnId; txn = ((Commit) request).partialTxn(); }
        else if (request instanceof ReadData) { txnId = ((ReadData) request).txnId; txn = ((ReadData) request).partialTxn(); }
        else return;
        Keys keys = keysOf(txn);
        if (keys != null && !keys.isEmpty())
            readKeys.merge(txnId, keys, Keys::with);
    }

    private static @Nullable Keys keysOf(@Nullable PartialTxn txn)
    {
        if (txn == null || txn.read() == null)
            return null;
        Seekables<?, ?> keys = txn.read().keys();
        return keys instanceof Keys ? (Keys) keys : null;
    }

    private @Nullable Pending examine(Id from, Id to, ReadData read)
    {
        Timestamp executeAt = read.executeAt();
        String kind = read instanceof StableThenRead ? "StableThenRead(" + ((StableThenRead) read).kind + ')' : read.getClass().getSimpleName();
        boolean crossEpoch = executeAt != null && executeAt.epoch() != read.txnId.epoch();
        boolean byOther = !from.equals(read.txnId.node);
        owner.observeCase(READ + kind + (crossEpoch ? ":cross-epoch" : "") + (byOther ? ":by-other" : ""), read.txnId + " at " + executeAt + " from " + from + " to " + to);
        Keys all = readKeys.get(read.txnId);
        if (executeAt == null || all == null || !(read.scope instanceof Participants))
            return null;
        Topology topology;
        try { topology = owner.topologies.apply(executeAt.epoch()); }
        catch (RuntimeException e) { return null; }
        if (topology == null)
            return null;
        Ranges owned = topology.rangesForNode(to);
        Keys expected = all.intersecting((Participants<?>) read.scope, Minimal).slice(owned, Minimal);
        if (expected.isEmpty())
            return null;
        PartialTxn slice = read.partialTxn();
        Keys omitted = Keys.EMPTY;
        String what = read.txnId + " at " + executeAt + " to " + to + " by " + kind;
        if (slice != null)
        {
            Keys sliceKeys = keysOf(slice);
            if (sliceKeys == null)
                return null;
            owner.observeCase(SLICE, what);
            owner.observeCase(SLICE + ':' + kind, what);
            omitted = expected.without(sliceKeys);
            if (!omitted.isEmpty())
            {
                what += ": slice read " + sliceKeys + " omits " + omitted + " of expected " + expected;
                owner.observeCase(OMITS, what);
            }
        }
        return new Pending(expected, omitted, what);
    }

    private void onReply(Pending p, Message reply)
    {
        if (!(reply instanceof ReadOk))
            return;
        ReadOk ok = (ReadOk) reply;
        Data data = ok.data;
        Keys lacking = Keys.EMPTY;
        for (accord.api.Key k : p.expected)
        {
            boolean has = data instanceof Map && ((Map<?, ?>) data).containsKey(k);
            if (!has && (ok.unavailable == null || !ok.unavailable.contains(k)))
                lacking = lacking.with(k);
        }
        if (lacking.isEmpty())
            return;
        Keys harmed = p.omitted.isEmpty() ? Keys.EMPTY : intersection(lacking, p.omitted);
        if (!harmed.isEmpty())
            owner.observeCase(HARM, p.what + "; ReadOk lacks " + harmed + " (data " + data + ", unavailable " + ok.unavailable + ')');
        Keys other = lacking.without(harmed);
        if (!other.isEmpty())
            owner.observeCase(CONTROL, p.what + "; ReadOk lacks " + other + " (data " + data + ", unavailable " + ok.unavailable + ')');
    }

    private static Keys intersection(Keys a, Keys b)
    {
        return a.without(a.without(b));
    }
}
