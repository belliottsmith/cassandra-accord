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
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import accord.api.Key;
import accord.impl.PrefixedIntHashKey;
import accord.impl.basic.Packet;
import accord.impl.list.ListResult;

/**
 * The bank workload's oracle ({@code -bank}, Track R Part F). The workload is an interpretation of the list store, not
 * a new store: each account is a key, its balance the initial balance plus the deltas of the transfers whose values
 * its list holds (a list operation's value has delta 0), so the list workload's own checks (the burn test's strict
 * serializability verifier, {@link ReplicaAgreement}, {@link ChosenValues}) apply unchanged to every bank operation.
 * A transfer appends one value to each of its accounts, whose deltas sum to zero; an audit reads every account.
 * <p>
 * Checked on every client reply that carries reads (Applied or RecoveryApplied):
 * <ul>
 * <li>atomic visibility: of each transfer, a read sees the value on all or none of the accounts it read (a fractured
 * read otherwise);</li>
 * <li>conservation: a read of every account (an audit, or a list read that happens to cover them) sums to the
 * initial total.</li>
 * </ul>
 * A violation is recorded when observed and thrown by {@link #check} (so at the next oracle check, or the run's end).
 */
public class BankOracle implements Oracle, DirectedNetwork.Listener
{
    public static class Violation extends AssertionError
    {
        public Violation(String message) { super(message); }
    }

    /** what the oracle examined, over all runs in this JVM (for {@link BankCheck} and diagnosis) */
    public static final AtomicLong READS = new AtomicLong(), AUDITS = new AtomicLong(), TRANSFERS_SEEN = new AtomicLong(),
                                   PARTIAL_COVERAGE = new AtomicLong(), VIOLATIONS = new AtomicLong(), NONEMPTY_AUDITS = new AtomicLong();

    /** the final audits' first outcomes by status (one without reads is suffixed -noread) */
    public static final java.util.concurrent.ConcurrentSkipListMap<String, AtomicLong> FINAL_STATUS = new java.util.concurrent.ConcurrentSkipListMap<>();
    public static final AtomicLong FINAL_AUDITS = new AtomicLong(), FINAL_AUDIT_TRANSFERS = new AtomicLong();
    public static final AtomicLong TRANSFERS = new AtomicLong(), MULTI_SHARD_TRANSFERS = new AtomicLong();

    /** a transfer's TxnId was assigned: count it, and whether its accounts span shards */
    static void transferShards(int shards)
    {
        TRANSFERS.incrementAndGet();
        if (shards > 1) MULTI_SHARD_TRANSFERS.incrementAndGet();
    }

    static final int INITIAL_BALANCE = 1000;

    final int accounts;
    /** per account, the delta of each value appended to it by a transfer */
    final List<Map<Integer, Integer>> deltas = new ArrayList<>();
    /** per account, the transfer (op) that appends each value */
    final List<Map<Integer, Integer>> transferOf = new ArrayList<>();
    /** per transfer op, its accounts and its value on each */
    final Map<Integer, int[][]> transfers = new HashMap<>();
    final List<String> violations = new ArrayList<>();
    /** the ops whose client has its outcome (any status but a heartbeat) */
    final java.util.Set<Long> replied = new java.util.HashSet<>();
    /** the final audit's op ({@code -bank-final-audit}), or -1 */
    long finalOp = -1;

    /** @return true if every op of {@code ops} other than the final audit has its outcome */
    boolean othersReplied(int ops)
    {
        int others = 0;
        for (long op : replied) if (op != finalOp) ++others;
        return others >= ops - 1;
    }

    BankOracle(int accounts)
    {
        this.accounts = accounts;
        for (int k = 0 ; k < accounts ; ++k)
        {
            deltas.add(new HashMap<>());
            transferOf.add(new HashMap<>());
        }
    }

    /**
     * Register transfer {@code op}, appending {@code values[i]} to account {@code keys[i]}: draws its deltas (one source
     * pays each other account 1-100), deterministically from {@code op}, so that the protocol never sees them
     */
    void registerTransfer(int op, int[] keys, int[] values)
    {
        Random random = new Random(0xBA4CL * 31 + op);
        int n = keys.length, source = random.nextInt(n), sum = 0;
        int[] d = new int[n];
        for (int i = 0 ; i < n ; ++i)
        {
            if (i == source) continue;
            d[i] = 1 + random.nextInt(100);
            sum += d[i];
        }
        d[source] = -sum;
        for (int i = 0 ; i < n ; ++i)
        {
            deltas.get(keys[i]).put(values[i], d[i]);
            transferOf.get(keys[i]).put(values[i], op);
        }
        transfers.put(op, new int[][] { keys.clone(), values.clone() });
    }

    @Override
    public void onClientReply(Packet reply)
    {
        if (!(reply.message instanceof ListResult)) return;
        ListResult.Status status = ((ListResult) reply.message).status();
        boolean first = status != ListResult.Status.HeartBeat && status != ListResult.Status.Other && replied.add(reply.replyId);
        if (first && reply.replyId == finalOp)
            FINAL_STATUS.computeIfAbsent(status + (((ListResult) reply.message).read == null ? "-noread" : ""), x -> new AtomicLong()).incrementAndGet();
        onResult(reply.replyId, (ListResult) reply.message);
    }

    void onResult(long replyId, ListResult result)
    {
        if (result.status() != ListResult.Status.Applied && result.status() != ListResult.Status.RecoveryApplied) return;
        if (result.read == null || result.responseKeys == null || result.responseKeys.isEmpty()) return;

        // the lists read, by account (null: not read)
        int[][] lists = new int[accounts][];
        int covered = 0;
        for (int i = 0 ; i < result.read.length ; ++i)
        {
            if (result.read[i] == null) continue;
            Key key = result.responseKeys.get(i);
            int k = ((PrefixedIntHashKey) key).key;
            if (k < 0 || k >= accounts || lists[k] != null) continue;
            lists[k] = result.read[i];
            ++covered;
        }
        if (covered == 0) return;
        READS.incrementAndGet();
        String what = "op " + replyId + " (" + result.txnId + ")";

        // atomic visibility of each transfer seen
        Map<Integer, Boolean> checked = new HashMap<>();
        for (int k = 0 ; k < accounts ; ++k)
        {
            if (lists[k] == null) continue;
            for (int value : lists[k])
            {
                Integer op = transferOf.get(k).get(value);
                if (op == null || checked.put(op, Boolean.TRUE) != null) continue;
                TRANSFERS_SEEN.incrementAndGet();
                int[][] transfer = transfers.get(op);
                StringBuilder missing = null;
                boolean partial = false;
                for (int i = 0 ; i < transfer[0].length ; ++i)
                {
                    int account = transfer[0][i];
                    if (lists[account] == null) { partial = true; continue; }
                    if (!contains(lists[account], transfer[1][i]))
                    {
                        if (missing == null) missing = new StringBuilder();
                        missing.append(' ').append(account).append(':').append(transfer[1][i]);
                    }
                }
                if (partial) PARTIAL_COVERAGE.incrementAndGet();
                if (missing != null)
                    violation(what + " read a fractured transfer op " + op + " (accounts " + java.util.Arrays.toString(transfer[0])
                              + "): seen on account " + k + " as " + value + ", but not" + missing);
            }
        }

        // conservation, if every account was read
        if (covered == accounts)
        {
            AUDITS.incrementAndGet();
            long total = 0, entries = 0;
            for (int k = 0 ; k < accounts ; ++k)
            {
                total += INITIAL_BALANCE;
                for (int value : lists[k])
                {
                    total += deltas.get(k).getOrDefault(value, 0);
                    ++entries;
                }
            }
            if (entries > 0) NONEMPTY_AUDITS.incrementAndGet();
            if (replyId == finalOp)
            {
                FINAL_AUDITS.incrementAndGet();
                FINAL_AUDIT_TRANSFERS.addAndGet(checked.size());
            }
            if (total != (long) INITIAL_BALANCE * accounts)
                violation(what + " audited a total of " + total + ", not " + (long) INITIAL_BALANCE * accounts);
        }
    }

    private static boolean contains(int[] list, int value)
    {
        for (int v : list) if (v == value) return true;
        return false;
    }

    private void violation(String message)
    {
        VIOLATIONS.incrementAndGet();
        violations.add(message);
    }

    @Override
    public void check()
    {
        if (!violations.isEmpty())
            throw new Violation("Bank invariant violated: " + violations.get(0) + (violations.size() > 1 ? " (and " + (violations.size() - 1) + " more)" : ""));
    }

    public static String stats()
    {
        return "transfers " + TRANSFERS.get() + " (multi-shard " + MULTI_SHARD_TRANSFERS.get() + ") reads " + READS.get() + " audits " + AUDITS.get() + " (with entries " + NONEMPTY_AUDITS.get() + ") transfers-seen " + TRANSFERS_SEEN.get()
               + " partially-covered " + PARTIAL_COVERAGE.get() + " final-audits " + FINAL_AUDITS.get() + " (transfers seen " + FINAL_AUDIT_TRANSFERS.get() + "; replies " + FINAL_STATUS + ")" + " violations " + VIOLATIONS.get();
    }
}
