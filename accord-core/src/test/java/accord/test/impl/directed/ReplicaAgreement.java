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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.impl.list.ListStore;
import accord.local.Command;
import accord.local.Node;
import accord.primitives.KeyDeps;
import accord.primitives.RangeDeps;
import accord.primitives.Routable;
import accord.primitives.RoutableKey;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.utils.Timestamped;

import static accord.primitives.Timestamp.Flag.REJECTED;

/**
 * Validates that replicas agree on the state of every transaction, by scanning the command stores of every node:
 *  - every replica that knows the executeAt decided for a transaction agrees on it
 *  - no transaction is both decided to execute and known to be invalidated
 *  - no transaction is decided to execute at a timestamp flagged REJECTED (i.e. after a replica rejected it as expired)
 *  - every replica that knows the stable dependencies of a transaction agrees on them, for keys they both replicate
 * And, for the data store, that each replica's values for each key are a prefix of every other replica's values.
 *
 * Note that replicas already validate that they do not receive conflicting decisions for a transaction,
 * but this permits us to detect disagreements between replicas that have not communicated with each other.
 */
public class ReplicaAgreement implements Oracle
{
    /**
     * whether to fail a transaction decided at an executeAt flagged REJECTED; fault-motivated (written for
     * rejected-no-medium-path, checkpoint 14), so off with {@link ScenarioOptions#hardOracles} (see
     * {@link RecoveryConformance.Provenance}); every other check here is general
     */
    boolean checkRejected = true;

    static class Decision
    {
        final Node.Id node;
        final int storeId;
        final Command command;

        Decision(Node.Id node, int storeId, Command command)
        {
            this.node = node;
            this.storeId = storeId;
            this.command = command;
        }

        @Override
        public String toString()
        {
            return node + ":" + storeId + "=" + command.saveStatus() + "@" + command.executeAtIfKnown();
        }
    }

    static final boolean CHECK_DEPS = !"false".equals(System.getProperty("accord.agreement.deps"));

    public static class Disagreement extends AssertionError
    {
        public Disagreement(String message)
        {
            super(message);
        }
    }

    final Iterable<Node> nodes;
    final OracleStats stats;

    public ReplicaAgreement(Iterable<Node> nodes, OracleStats stats)
    {
        this.nodes = nodes;
        this.stats = stats;
    }

    @Override
    public void check()
    {
        checkCommands();
        checkData(nodes, stats, executes);
    }

    /** the transactions decided to execute, by the last {@link #checkCommands} (for {@link #checkData}) */
    @Nullable Map<TxnId, Decision> executes;

    public void checkCommands()
    {
        Map<TxnId, Decision> executes = new HashMap<>();
        this.executes = executes;
        Map<TxnId, Decision> invalidated = new HashMap<>();
        Map<TxnId, List<Decision>> stable = new HashMap<>();
        // commands whose (committed or stable) dependencies are known, for following dependencies transitively
        Map<TxnId, List<Decision>> withDeps = new HashMap<>();
        Map<RoutingKey, Set<TxnId>> byKey = new HashMap<>();
        LocalCommands.forEach(nodes, (node, store, txnId, command) -> {
            Decision decision = new Decision(node.id(), store.id(), command);
            if (command.participants() != null && txnId.is(Routable.Domain.Key))
            {
                for (Routable key : command.participants().owns())
                    byKey.computeIfAbsent((RoutingKey) key, ignore -> new HashSet<>()).add(txnId);
            }
            if (command.known().isInvalidated())
            {
                invalidated.putIfAbsent(txnId, decision);
                Decision conflict = executes.get(txnId);
                if (conflict != null)
                    throw new Disagreement(txnId + " is invalidated at " + decision + " but decided to execute at " + conflict);
            }
            else if (command.known().isExecuteAtKnown())
            {
                // a REJECTED vote may be ignored only by the fast and medium paths, which decide txnId
                if (checkRejected && command.executeAt().is(REJECTED))
                    throw new Disagreement(txnId + " is decided to execute at " + command.executeAt() + ", which is flagged REJECTED, at " + decision);
                Decision prev = executes.putIfAbsent(txnId, decision);
                if (prev != null && !prev.command.executeAt().equals(command.executeAt()))
                    throw new Disagreement(txnId + " has executeAt " + command.executeAt() + " at " + decision + " but " + prev.command.executeAt() + " at " + prev);
                Decision conflict = invalidated.get(txnId);
                if (conflict != null)
                    throw new Disagreement(txnId + " is decided to execute at " + decision + " but invalidated at " + conflict);
            }

            if (command.hasBeen(Status.Committed) && !command.hasBeen(Status.Truncated) && command.partialDeps() != null)
            {
                withDeps.computeIfAbsent(txnId, ignore -> new ArrayList<>()).add(decision);
                if (command.hasBeen(Status.Stable))
                    stable.computeIfAbsent(txnId, ignore -> new ArrayList<>()).add(decision);
            }
        });

        // Replicas may legitimately know different (compatible) dependencies for a transaction; e.g. a dependency
        // that is decided to execute after the transaction, or that is invalidated, is redundant; as is any dependency
        // implied transitively by another dependency that executes before the transaction (dependencies are
        // transitively reduced by CommandsForKey). But every replica that knows the stable dependencies for a key must
        // (transitively) know every conflicting transaction decided to execute before it.
        if (!CHECK_DEPS)
            return;

        Map<TxnId, Map<RoutingKey, Set<TxnId>>> depsByTxnAndKey = new HashMap<>();
        for (Map.Entry<TxnId, List<Decision>> e : withDeps.entrySet())
        {
            Map<RoutingKey, Set<TxnId>> depsForTxn = depsByTxnAndKey.computeIfAbsent(e.getKey(), ignore -> new HashMap<>());
            for (Decision decision : e.getValue())
            {
                KeyDeps keyDeps = decision.command.partialDeps().keyDeps;
                for (int i = 0 ; i < keyDeps.keys().size() ; ++i)
                    depsForTxn.computeIfAbsent(keyDeps.keys().get(i), ignore -> new HashSet<>()).addAll(keyDeps.txnIdsForKeyIndex(i));
                // range dependencies (e.g. the sync points of bootstrapping after a topology change) may also imply ordering
                RangeDeps rangeDeps = decision.command.partialDeps().rangeDeps;
                if (!rangeDeps.isEmpty())
                {
                    for (RoutingKey key : byKey.keySet())
                        rangeDeps.forEachUniqueTxnId(key, id -> depsForTxn.computeIfAbsent(key, ignore -> new HashSet<>()).add(id));
                }
            }
        }

        for (Map.Entry<TxnId, List<Decision>> e : stable.entrySet())
        {
            TxnId txnId = e.getKey();
            // we check the dependencies of key transactions (not e.g. of the sync points of bootstrapping)
            if (!txnId.is(Routable.Domain.Key))
                continue;
            Timestamp executeAt = e.getValue().get(0).command.executeAt();
            for (Decision decision : e.getValue())
            {
                KeyDeps keyDeps = decision.command.partialDeps().keyDeps;
                for (Routable owned : decision.command.participants().owns())
                {
                    RoutingKey key = (RoutingKey) owned;
                    Set<TxnId> conflicts = byKey.get(key);
                    if (conflicts == null)
                        continue;

                    int keyIndex = keyDeps.keys().indexOf(key);
                    List<TxnId> mine = keyIndex < 0 ? List.of() : keyDeps.txnIdsForKeyIndex(keyIndex);
                    RangeDeps rangeDeps = decision.command.partialDeps().rangeDeps;
                    if (!rangeDeps.isEmpty())
                    {
                        List<TxnId> withRanges = new ArrayList<>(mine);
                        rangeDeps.forEachUniqueTxnId(key, withRanges::add);
                        mine = withRanges;
                    }
                    for (TxnId depId : conflicts)
                    {
                        if (depId.equals(txnId) || mine.contains(depId) || !txnId.witnesses(depId))
                            continue;

                        Decision depDecision = executes.get(depId);
                        if (depDecision == null || depDecision.command.executeAt().compareTo(executeAt) >= 0)
                            continue;

                        if (!reachesTransitively(mine, depId, key, executeAt, executes, depsByTxnAndKey))
                            throw new Disagreement(txnId + "@" + executeAt + " is missing dependency " + depId + "@" + depDecision.command.executeAt() + " for " + key + " at " + decision + " (deps " + mine + ")");
                    }
                }
            }
        }
    }

    /**
     * A diagnosis of latent harm (not an oracle: it does not fail the run): the stable dependencies replicas know that
     * lack a conflicting transaction that no replica yet knows to be decided (nor invalidated), but that may already
     * have been chosen to execute before (see {@link ChosenValues#possiblyChosen}), and that no dependency implies
     * transitively. Once such a transaction's decision becomes known to a replica, {@link #checkCommands} (or, if it is
     * decided otherwise, {@link ChosenValues}) fails the run; so at the end of a run these are inconsistencies left
     * undetected only because the transaction was never decided (e.g. it was lost to its client).
     *
     * @return a description of each (transaction, missing dependency, key) found
     */
    public List<String> latentMissingDeps(java.util.function.Function<TxnId, List<Timestamp>> possiblyChosen)
    {
        Map<TxnId, Decision> executes = new HashMap<>();
        Set<TxnId> invalidated = new HashSet<>();
        Map<TxnId, List<Decision>> stable = new HashMap<>();
        Map<TxnId, List<Decision>> withDeps = new HashMap<>();
        Map<RoutingKey, Set<TxnId>> byKey = new HashMap<>();
        LocalCommands.forEach(nodes, (node, store, txnId, command) -> {
            Decision decision = new Decision(node.id(), store.id(), command);
            if (command.participants() != null && txnId.is(Routable.Domain.Key))
            {
                for (Routable key : command.participants().owns())
                    byKey.computeIfAbsent((RoutingKey) key, ignore -> new HashSet<>()).add(txnId);
            }
            if (command.known().isInvalidated()) invalidated.add(txnId);
            else if (command.known().isExecuteAtKnown()) executes.putIfAbsent(txnId, decision);
            if (command.hasBeen(Status.Committed) && !command.hasBeen(Status.Truncated) && command.partialDeps() != null)
            {
                withDeps.computeIfAbsent(txnId, ignore -> new ArrayList<>()).add(decision);
                if (command.hasBeen(Status.Stable))
                    stable.computeIfAbsent(txnId, ignore -> new ArrayList<>()).add(decision);
            }
        });

        Map<TxnId, Map<RoutingKey, Set<TxnId>>> depsByTxnAndKey = new HashMap<>();
        for (Map.Entry<TxnId, List<Decision>> e : withDeps.entrySet())
        {
            Map<RoutingKey, Set<TxnId>> depsForTxn = depsByTxnAndKey.computeIfAbsent(e.getKey(), ignore -> new HashMap<>());
            for (Decision decision : e.getValue())
            {
                KeyDeps keyDeps = decision.command.partialDeps().keyDeps;
                for (int i = 0 ; i < keyDeps.keys().size() ; ++i)
                    depsForTxn.computeIfAbsent(keyDeps.keys().get(i), ignore -> new HashSet<>()).addAll(keyDeps.txnIdsForKeyIndex(i));
            }
        }

        List<String> found = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Map<TxnId, List<Timestamp>> chosenOf = new HashMap<>();
        for (Map.Entry<TxnId, List<Decision>> e : stable.entrySet())
        {
            TxnId txnId = e.getKey();
            if (!txnId.is(Routable.Domain.Key))
                continue;
            Timestamp executeAt = e.getValue().get(0).command.executeAt();
            for (Decision decision : e.getValue())
            {
                if (!decision.command.partialDeps().rangeDeps.isEmpty())
                    continue; // (single epoch key transactions only)
                KeyDeps keyDeps = decision.command.partialDeps().keyDeps;
                for (Routable owned : decision.command.participants().owns())
                {
                    RoutingKey key = (RoutingKey) owned;
                    Set<TxnId> conflicts = byKey.get(key);
                    if (conflicts == null)
                        continue;
                    int keyIndex = keyDeps.keys().indexOf(key);
                    List<TxnId> mine = keyIndex < 0 ? List.of() : keyDeps.txnIdsForKeyIndex(keyIndex);
                    for (TxnId depId : conflicts)
                    {
                        if (depId.equals(txnId) || mine.contains(depId) || !txnId.witnesses(depId)
                            || executes.containsKey(depId) || invalidated.contains(depId))
                            continue;
                        for (Timestamp at : chosenOf.computeIfAbsent(depId, possiblyChosen))
                        {
                            if (at.compareTo(executeAt) >= 0)
                                continue;
                            OracleStats scratch = new OracleStats();
                                            if (!new ReplicaAgreement(nodes, scratch).reachesTransitively(mine, depId, key, executeAt, executes, depsByTxnAndKey)
                                && seen.add(txnId + ">" + depId + "@" + key))
                                found.add(txnId + "@" + executeAt + " lacks " + depId + " (may be chosen at " + at + ", undecided) for " + key + " at " + decision + " (deps " + mine + ")");
                            break;
                        }
                    }
                }
            }
        }
        return found;
    }

    /**
     * @return true if {@code find} is a transitive dependency (for {@code key}) of some member of {@code deps} that is
     *         decided to execute before {@code before}, or if this cannot be ruled out because the dependencies of some
     *         such member are not known
     */
    private boolean reachesTransitively(List<TxnId> deps, TxnId find, RoutingKey key, Timestamp before, Map<TxnId, Decision> executes, Map<TxnId, Map<RoutingKey, Set<TxnId>>> depsByTxnAndKey)
    {
        ArrayDeque<TxnId> queue = new ArrayDeque<>(deps);
        Set<TxnId> visited = new HashSet<>(deps);
        boolean sawUnknown = false;
        while (!queue.isEmpty())
        {
            TxnId next = queue.poll();
            Decision decision = executes.get(next);
            if (decision == null || decision.command.executeAt().compareTo(before) >= 0)
                continue; // does not execute before, so does not imply ordering

            Map<RoutingKey, Set<TxnId>> nextDeps = depsByTxnAndKey.get(next);
            Set<TxnId> forKey = nextDeps == null ? null : nextDeps.get(key);
            if (forKey == null)
            {
                sawUnknown = true; // cannot rule out this route
                continue;
            }

            if (forKey.contains(find))
            {
                ++stats.transitive;
                return true;
            }

            for (TxnId dep : forKey)
            {
                if (visited.add(dep))
                    queue.add(dep);
            }
        }
        if (sawUnknown)
            ++stats.inconclusive;
        return sawUnknown;
    }

    /** whether some command store of {@code node} owns {@code key} now and has it safe to read (bootstrapped) */
    static boolean readable(Node node, RoutableKey key)
    {
        for (accord.local.CommandStore store : node.commandStores().all())
        {
            if (!store.unsafeGetRangesForEpoch().currentRanges().contains(key)) continue;
            Map.Entry<accord.primitives.Timestamp, accord.primitives.Ranges> last = store.unsafeGetSafeToRead().lastEntry();
            if (last != null && last.getValue().contains(key)) return true;
        }
        return false;
    }

    /**
     * the bootstrap point of {@code key} at {@code node}: the TxnId at which the latest bootstrap including the key
     * began, at a command store owning it now (the start of the latest run of {@code bootstrapBeganAt} entries holding
     * the key: they are rolled over); null if none
     */
    static @Nullable TxnId bootstrapPoint(Node node, RoutableKey key)
    {
        TxnId point = null;
        for (accord.local.CommandStore store : node.commandStores().all())
        {
            if (!store.unsafeGetRangesForEpoch().currentRanges().contains(key)) continue;
            TxnId start = null;
            for (Map.Entry<TxnId, accord.primitives.Ranges> e : store.unsafeGetBootstrapBeganAt().entrySet())
            {
                if (!e.getValue().contains(key)) start = null;
                else if (start == null) start = e.getKey();
            }
            if (start != null && (point == null || start.compareTo(point) > 0)) point = start;
        }
        return point;
    }

    /**
     * the epoch since which a command store of {@code node} has owned {@code key} without a break, up to now; -1 if
     * none owns it now
     */
    static long ownedSince(Node node, RoutableKey key)
    {
        long since = -1;
        for (accord.local.CommandStore store : node.commandStores().all())
        {
            accord.local.CommandStores.RangesForEpoch ranges = store.unsafeGetRangesForEpoch();
            int i = ranges.floorIndex(Long.MAX_VALUE);
            if (i < 0 || !ranges.rangesAtIndex(i).contains(key)) continue;
            while (i > 0 && ranges.rangesAtIndex(i - 1).contains(key)) --i;
            long epoch = ranges.epochAtIndex(i);
            if (since < 0 || epoch < since) since = epoch;
        }
        return since;
    }

    /** see {@link #checkData(Iterable, OracleStats, Map)} */
    public static void checkData(Iterable<Node> nodes)
    {
        checkData(nodes, new OracleStats(), null);
    }

    /**
     * Each replica's values for a key must be a prefix of any other replica's (values are only ever appended).
     * (Track A R69-R70) A value with blind appends ({@link ListStore#hasBlindAppends}) at a replica that cannot yet
     * read the key (not bootstrapped) may lack the writes ordered before its bootstrap until its fetch completes, so
     * it is deferred: its base (a full value: self-contained) is compared as a prefix as above, and its appends are
     * checked against the writes the replicas applied to the key ({@link ListStore#applied}): every append is a
     * write some replica applied (here, or at a fetch's source), by a transaction decided to execute at its executeAt ({@code executes}, if given) and
     * appending the same element wherever else it was applied (no extra or altered append; other replicas may not
     * have applied it yet), and, from the replica's bootstrap point B for the key (or its base, if later) to its
     * latest append, every write to the key applied anywhere and begun in an epoch since which the replica owns the key
     * and, if its bootstrap has begun, at or after its bootstrap point (a TxnId coordinated with it as a replica and
     * ordered after the bootstrap, so applied here in executeAt order) is among its appends, and none is a full write
     * (which would be its base). Writes begun earlier may have reached it only by the fetch (the bootstrap's smear),
     * so may be absent. At a replica that no longer owns the key only the first check applies
     * ({@link OracleStats#deferredUnanchored}).
     */
    public static void checkData(Iterable<Node> nodes, OracleStats stats, @Nullable Map<TxnId, Decision> executes)
    {
        Map<RoutableKey, int[]> longest = new HashMap<>();
        Map<RoutableKey, Node.Id> longestAt = new HashMap<>();
        List<Map.Entry<Node, Map.Entry<RoutableKey, Timestamped<int[]>>>> deferred = new ArrayList<>();
        for (Node node : nodes)
        {
            NavigableMap<RoutableKey, Timestamped<int[]>> data = ((ListStore) node.commandStores().dataStore()).copyOfCurrentData();
            for (Map.Entry<RoutableKey, Timestamped<int[]>> e : data.entrySet())
            {
                int[] values = e.getValue().data;
                if (ListStore.hasBlindAppends(e.getValue()) && !readable(node, e.getKey()))
                {
                    deferred.add(Map.entry(node, e));
                    values = ListStore.blindBase(e.getValue()).data;
                    if (values.length == 0) continue;
                }
                int[] prev = longest.get(e.getKey());
                if (prev == null)
                {
                    longest.put(e.getKey(), values);
                    longestAt.put(e.getKey(), node.id());
                    continue;
                }

                int[] shorter = prev.length <= values.length ? prev : values;
                int[] longer = prev.length <= values.length ? values : prev;
                if (!Arrays.equals(shorter, 0, shorter.length, longer, 0, shorter.length))
                    throw new Disagreement(e.getKey() + " has " + Arrays.toString(values) + " at " + node.id() + " but " + Arrays.toString(prev) + " at " + longestAt.get(e.getKey()));

                if (longer == values)
                {
                    longest.put(e.getKey(), values);
                    longestAt.put(e.getKey(), node.id());
                }
            }
        }
        for (Map.Entry<Node, Map.Entry<RoutableKey, Timestamped<int[]>>> d : deferred)
        {
            Node node = d.getKey();
            RoutableKey key = d.getValue().getKey();
            Timestamped<int[]> value = d.getValue().getValue();
            ++stats.deferredData;
            // the writes the replicas applied to the key, by executeAt
            TreeMap<Timestamp, ListStore.Applied> writes = new TreeMap<>();
            for (Node other : nodes)
            {
                for (Map.Entry<Timestamp, ListStore.Applied> w : ((ListStore) other.commandStores().dataStore()).applied(key).entrySet())
                {
                    ListStore.Applied prev = writes.putIfAbsent(w.getKey(), w.getValue());
                    if (prev != null && (prev.blind != w.getValue().blind || !Arrays.equals(prev.data, w.getValue().data) || !prev.txnId.equals(w.getValue().txnId)))
                        throw new Disagreement(key + " written at " + w.getKey() + " by " + prev.txnId + " " + Arrays.toString(prev.data) + " and by " + w.getValue().txnId + " " + Arrays.toString(w.getValue().data));
                }
            }
            Timestamp[] at = ListStore.blindAppendAts(value);
            int[] appended = ListStore.blindAppendValues(value);
            Set<Timestamp> mine = new HashSet<>();
            for (int i = 0 ; i < at.length ; ++i)
            {
                mine.add(at[i]);
                ListStore.Applied w = writes.get(at[i]);
                Decision decided = w == null || executes == null ? null : executes.get(w.txnId);
                String problem = w == null ? "applied by no replica" : !w.blind || w.data[0] != appended[i] ? "but written " + Arrays.toString(w.data)
                                 : executes != null && (decided == null || !at[i].equals(decided.command.executeAtIfKnown())) ? "but " + w.txnId + " is decided at " + decided : null;
                if (problem != null)
                    throw new Disagreement(key + " has blind append " + appended[i] + "@" + at[i] + " at " + node.id() + " (not bootstrapped), " + problem);
            }
            long since = ownedSince(node, key);
            if (since < 0)
            {
                ++stats.deferredUnanchored;
                continue;
            }
            TxnId bootstrap = bootstrapPoint(node, key);
            Timestamp base = ListStore.blindBase(value).timestamp;
            for (Map.Entry<Timestamp, ListStore.Applied> w : writes.subMap(base, false, value.timestamp, true).entrySet())
            {
                TxnId txnId = w.getValue().txnId;
                if (txnId.epoch() < since || (bootstrap != null && txnId.compareTo(bootstrap) < 0) || mine.contains(w.getKey()))
                    continue;
                throw new Disagreement(key + " at " + node.id() + " (owner since epoch " + since + ", not bootstrapped" + (bootstrap == null ? "" : " since " + bootstrap) + ") lacks " + (w.getValue().blind ? "blind append " + w.getValue().data[0] : "full write " + Arrays.toString(w.getValue().data))
                                       + "@" + w.getKey() + " (" + w.getValue().txnId + ") before its append at " + value.timestamp);
            }
        }
    }
}
