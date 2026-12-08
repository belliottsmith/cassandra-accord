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
        checkData(nodes);
    }

    public void checkCommands()
    {
        Map<TxnId, Decision> executes = new HashMap<>();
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

    /**
     * Each replica's values for a key must be a prefix of any other replica's (values are only ever appended); a value
     * with blind appends is compared only where the replica can read the key (see {@link ListStore#hasBlindAppends})
     */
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

    public static void checkData(Iterable<Node> nodes)
    {
        Map<RoutableKey, int[]> longest = new HashMap<>();
        Map<RoutableKey, Node.Id> longestAt = new HashMap<>();
        Map<RoutableKey, accord.primitives.Timestamp> longestTs = new HashMap<>();
        List<Map.Entry<Node.Id, Map.Entry<RoutableKey, Timestamped<int[]>>>> deferred = new ArrayList<>();
        for (Node node : nodes)
        {
            NavigableMap<RoutableKey, Timestamped<int[]>> data = ((ListStore) node.commandStores().dataStore()).copyOfCurrentData();
            for (Map.Entry<RoutableKey, Timestamped<int[]>> e : data.entrySet())
            {
                int[] values = e.getValue().data;
                // (Track A R69) a value with blind appends at a replica that cannot yet read the key (not bootstrapped)
                // may lack the writes before its bootstrap, which it holds once its fetch completes (merged by union:
                // ListStore.BlindValue); not comparable until then. Full values are self-contained and always compared
                if (ListStore.hasBlindAppends(e.getValue()) && !readable(node, e.getKey()))
                {
                    deferred.add(Map.entry(node.id(), e));
                    continue;
                }
                int[] prev = longest.get(e.getKey());
                if (prev == null)
                {
                    longest.put(e.getKey(), values);
                    longestAt.put(e.getKey(), node.id());
                    longestTs.put(e.getKey(), e.getValue().timestamp);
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
                    longestTs.put(e.getKey(), e.getValue().timestamp);
                }
            }
        }
        // (Track A R69) the deferred values: their blind appends up to the longest value's timestamp (which it holds,
        // as values are complete through their timestamp) must be a contiguous run of it (writes after a replica's
        // bootstrap apply in order, so its appends after its last full value are consecutive writes)
        for (Map.Entry<Node.Id, Map.Entry<RoutableKey, Timestamped<int[]>>> d : deferred)
        {
            RoutableKey key = d.getValue().getKey();
            int[] ref = longest.get(key);
            if (ref == null) continue;
            int[] appended = ListStore.blindAppendsUpTo(d.getValue().getValue(), longestTs.get(key));
            if (appended.length == 0) continue;
            boolean found = false;
            for (int p = 0 ; !found && p + appended.length <= ref.length ; ++p)
                found = Arrays.equals(ref, p, p + appended.length, appended, 0, appended.length);
            if (!found)
                throw new Disagreement(key + " has blind appends " + Arrays.toString(appended) + " at " + d.getKey() + " (not bootstrapped) not in " + Arrays.toString(ref) + " at " + longestAt.get(key));
        }
    }
}
