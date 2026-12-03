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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import javax.annotation.Nullable;

import accord.api.RoutingKey;
import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.BeginRecovery;
import accord.messages.Commit;
import accord.messages.PreAccept;
import accord.messages.Request;
import accord.primitives.AbstractUnseekableKeys;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.PartialDeps;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;

/**
 * Measurement only (Track R, plans/tracks/R-coverage.md B.2 and B.4): the relationship census. Which relationships
 * between conflicting transactions the runs achieve, classified by the oracle (the replicas' own command state), not
 * by the generator's genes. Off by default: a separate tool, attached as a {@link DirectedNetwork.Listener} through
 * {@link DirectedBurn.Result#onAttach}; it changes nothing in a run (Fingerprints identical).
 * <p>
 * For each recovery R of a transaction X (a BeginRecovery ballot b > 0, by its coordinator), its quorum Q is the
 * replicas whose RecoverOk reached R's coordinator before R's next round (an Accept, NotAccept, Commit or Apply of X at
 * ballot b, or a higher BeginRecovery of X, sent by R's coordinator; else the end of the run), plus its own node if
 * it replicates X (its state read when its first reply arrived). For each replica n of Q and key k of X, the state of
 * every transaction on k is read from n's command store owning X's k, when n sent its reply. For each other
 * transaction Y sharing k with X and conflicting with it (L's kind witnesses E's, or E's L's: two reads are skipped),
 * once per (R, Y, k), with E < L the pair in TxnId order and Q_k the members of Q replicating k (B1-B3, B6 and B9
 * need L's kind to witness E's; B4 E's to witness L's):
 * <ul>
 * <li>B1: Y = L decided (committed .. applied) at some of Q_k without E in its deps at k (variants: at part of Q_k, at all);</li>
 * <li>B2: Y = L decided at Q_k, every decided copy witnessing E;</li>
 * <li>B3: Y = L accepted (slow or medium) with executeAt > t0(E) without E in its deps, undecided at Q_k;</li>
 * <li>B4: Y = E with executeAt > t0(L) at some of Q_k: accepted or committed (not stable) with L in its deps there
 *     (B4a, as the replicas' WAIT_UNSTABLE_DEP), accepted without L (B4b, as WAIT_ACCEPTED);</li>
 * <li>B5: Y = E stable (B5s) or invalidated (B5i) at some of Q_k;</li>
 * <li>B6: Y = L with a privileged coordinator, whose own copy of L (at R's close) lacks E in its deps at k;</li>
 * <li>B7: crossed recoveries: a recovery of Y began before R closed, some replica answered it with X undecided, and Y
 *     is undecided at Q_k;</li>
 * <li>B8: inversion: Y = E with executeAt (accepted or decided) above t0(L) at some of Q_k;</li>
 * <li>B9: a bridge Z on k with E < Z < L: at some of Q_k, L's deps at k hold Z but not E, and Z's hold E;</li>
 * <li>B10: a recovery of a transaction of several keys whose relations (the set of B-labels per key) differ by key.</li>
 * </ul>
 * Every row is counted again with the suffix {@code |X<=PA at Q} for the recoveries that must infer X's fast path (X at
 * most pre-accepted at every member of Q), where the relations decide the recovery's outcome.
 * Predicates are independent (a (R, Y, k) may count under several); rows indented without a B-label are the
 * remaining states, for completeness. The replicas' reply branch events ({@code RECOVER_REPLY_*}, counted per reply
 * and visited transaction, and only for the transactions the replica's rule visits) are printed beside, as a rough
 * cross-check. Output goes to stdout with the runs' logging: read it with {@code grep -A80 'RELATION-CENSUS final'}.
 * <p>
 * Usage: {@code RelationCensus [-configs @control|name,...] [-runs N | -seconds S] [-seed s] [-arms "name=params[;shared overrides]|..."]
 * [shared options]}; shared options default to the benchmarks' ({@code -keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7
 * -votes 0.5 -gates 0.3}). Arms run matched seeds, interleaved; {@code -seconds} bounds each arm's run CPU time
 * separately (an arm that reaches it stops; the others continue).
 */
public final class RelationCensus implements DirectedNetwork.Listener
{
    static final String[] ROWS = {
        "recoveries with Q",
        "recoveries with a conflicting transaction at Q",
        "pairs (R,Y,k) not conflicting (by kind), skipped",
        "pairs (R,Y,k): X = E (Y later)",
        "pairs (R,Y,k): X = L (Y earlier)",
        "   L's kind does not witness E's",
        "B1 L decided at part of Q_k, not witnessing E",
        "B1 L decided at all of Q_k, not witnessing E",
        "B2 L decided at Q_k, witnessing E",
        "B3 L accepted ts>t0(E), not witnessing E, undecided at Q_k",
        "   L accepted, witnessing E, undecided at Q_k",
        "   L pre-accepted at most at Q_k",
        "   L unknown at Q_k",
        "   E's kind does not witness L's",
        "B4a E accepted or committed (unstable) ts'>t0(L), deps hold L",
        "B4b E accepted ts'>t0(L), deps lack L",
        "   E committed (unstable) ts'>t0(L), deps lack L",
        "   E accepted or committed ts'>t0(L), deps unknown",
        "B5s E stable at Q_k",
        "   E committed, not stable, at Q_k",
        "B5i E invalidated at Q_k",
        "   E pre-accepted at most at Q_k",
        "   E unknown at Q_k",
        "B6 L privileged, its coordinator's deps lack E",
        "B6 L privileged, its coordinator's deps unknown",
        "B7 crossed: recovery of Y saw X undecided, Y undecided at Q_k",
        "B8 inversion: E's executeAt > t0(L) at Q_k",
        "B9 bridge E<Z<L: L witnesses Z not E, Z witnesses E",
        "B10 multi-key recoveries with relations",
        "B10 relations differ across keys",
        "self-addressed BeginRecovery (diagnostic)",
    };

    /** a transaction's state at one replica's store, for one key */
    static final class St
    {
        final Status status;
        final @Nullable Timestamp executeAt;
        /** the transactions in its deps at the key, or null if its deps are unknown */
        final @Nullable Set<TxnId> deps;

        St(Status status, @Nullable Timestamp executeAt, @Nullable Set<TxnId> deps)
        {
            this.status = status;
            this.executeAt = executeAt;
            this.deps = deps;
        }

        boolean decided() { return status.compareTo(Status.PreCommitted) >= 0 && status.compareTo(Status.Applied) <= 0; }
        boolean invalidated() { return status == Status.Invalidated; }
        boolean accepted() { return status == Status.AcceptedSlow || status == Status.AcceptedMedium; }
        boolean knownBeyondPreAccept() { return status.compareTo(Status.PreAccepted) > 0; }
        @Nullable Boolean witnesses(TxnId t) { return deps == null ? null : deps.contains(t); }
    }

    static final class Recovery
    {
        final TxnId txnId;
        final Ballot ballot;
        final Id coordinator;
        final FullRoute<?> route;
        final long firstSeq;
        boolean closed;
        final Set<Long> requests = new HashSet<>();
        /** per replica, per key, the states it answered with (once its reply was sent) */
        final Map<Id, Map<RoutingKey, Map<TxnId, St>>> answered = new HashMap<>();
        /** the replicas whose reply reached the coordinator before the close */
        final Set<Id> heard = new TreeSet<>();

        Recovery(TxnId txnId, Ballot ballot, Id coordinator, FullRoute<?> route, long firstSeq)
        {
            this.txnId = txnId;
            this.ballot = ballot;
            this.coordinator = coordinator;
            this.route = route;
            this.firstSeq = firstSeq;
        }
    }

    final Map<Id, Node> nodes;
    final Map<String, Long> run = new TreeMap<>();
    /** every transaction's keys, from its routes */
    final Map<TxnId, Set<RoutingKey>> keysOf = new HashMap<>();
    final List<Recovery> recoveries = new ArrayList<>();
    final Map<List<Object>, Recovery> byKey = new HashMap<>();
    /** (coordinator, request id) of BeginRecovery requests, to their recovery */
    final Map<List<Object>, Recovery> byRequest = new HashMap<>();
    long seq;

    RelationCensus(Map<Id, Node> nodes)
    {
        this.nodes = nodes;
    }

    /** the suffix of the rows counted again for recoveries that must infer X's fast path (see {@link #close}) */
    static final String INFER = " |X<=PA at Q";
    /** whether the recovery being classified must infer X's fast path */
    boolean inferring;

    void count(String row)
    {
        run.merge(row, 1L, Long::sum);
        if (inferring) run.merge(row + INFER, 1L, Long::sum);
    }

    static Set<RoutingKey> keys(@Nullable FullRoute<?> route)
    {
        Set<RoutingKey> keys = new TreeSet<>();
        if (route instanceof AbstractUnseekableKeys)
            for (RoutingKey k : (AbstractUnseekableKeys) route) keys.add(k);
        return keys;
    }

    static Ballot ballotOf(Request request)
    {
        if (request instanceof Accept) return ((Accept) request).ballot;
        if (request instanceof Accept.NotAccept) return ((Accept.NotAccept) request).ballot;
        if (request instanceof Commit) return ((Commit) request).ballot;
        if (request instanceof Apply) return ((Apply) request).ballot;
        return null;
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        ++seq;
        if (message.isFromClient()) return;
        if (message.isReply())
        {
            Recovery r = byRequest.get(List.of(message.dst(), message.requestId()));
            if (r != null && message.message() instanceof BeginRecovery.RecoverOk && !r.answered.containsKey(message.src()))
                r.answered.put(message.src(), snapshot(message.src(), r));
            return;
        }
        Request request = (Request) message.message();
        TxnId txnId = request.primaryTxnId();
        if (txnId == null) return;
        if (request instanceof PreAccept) keysOf.computeIfAbsent(txnId, t -> keys(((PreAccept) request).route));
        if (request instanceof BeginRecovery)
        {
            BeginRecovery br = (BeginRecovery) request;
            keysOf.computeIfAbsent(txnId, t -> keys(br.route));
            // a higher ballot from the same coordinator closes its earlier recoveries of the transaction
            for (Recovery r : recoveries)
                if (!r.closed && r.txnId.equals(txnId) && r.coordinator.equals(message.src()) && r.ballot.compareTo(br.ballot) < 0) close(r);
            Recovery r = byKey.computeIfAbsent(List.of(txnId, br.ballot, message.src()), k -> {
                Recovery nr = new Recovery(txnId, br.ballot, message.src(), br.route, seq);
                recoveries.add(nr);
                return nr;
            });
            r.requests.add(message.requestId());
            byRequest.put(List.of(message.src(), message.requestId()), r);
            if (message.dst().equals(message.src())) count("self-addressed BeginRecovery (diagnostic)");
            return;
        }
        Ballot ballot = ballotOf(request);
        if (ballot == null) return;
        Recovery r = byKey.get(List.of(txnId, ballot, message.src()));
        if (r != null && !r.closed) close(r);
    }

    @Override
    public void onDeliver(DirectedNetwork.InFlight message)
    {
        ++seq;
        if (!message.isReply() || !(message.message() instanceof BeginRecovery.RecoverOk)) return;
        Recovery r = byRequest.get(List.of(message.dst(), message.requestId()));
        if (r == null || r.closed) return;
        r.heard.add(message.src());
        // the coordinator answers itself locally: its state once the first reply arrives
        if (!r.answered.containsKey(r.coordinator)) r.answered.put(r.coordinator, snapshot(r.coordinator, r));
    }

    /** the states of the transactions on X's keys at node n's stores owning them */
    Map<RoutingKey, Map<TxnId, St>> snapshot(Id id, Recovery r)
    {
        Map<RoutingKey, Map<TxnId, St>> out = new TreeMap<>();
        Node node = nodes.get(id);
        if (node == null) return out;
        for (RoutingKey k : keys(r.route))
        {
            DelayedCommandStore store = storeOwning(node, r.txnId, k);
            if (store == null) continue;
            Map<TxnId, St> states = new TreeMap<>();
            for (Map.Entry<TxnId, Set<RoutingKey>> e : keysOf.entrySet())
            {
                if (!e.getValue().contains(k)) continue;
                Command c = LocalCommands.get(store, e.getKey());
                states.put(e.getKey(), c == null ? new St(Status.NotDefined, null, null) : stateOf(c, k));
            }
            out.put(k, states);
        }
        return out;
    }

    St stateOf(Command c, RoutingKey k)
    {
        PartialDeps pd = c.partialDeps();
        Set<TxnId> deps = null;
        if (pd != null)
        {
            deps = new HashSet<>();
            for (TxnId t : keysOf.keySet())
                if (pd.keyDeps.participants(t).contains(k)) deps.add(t);
        }
        return new St(c.status(), c.executeAt(), deps);
    }

    static @Nullable DelayedCommandStore storeOwning(Node node, TxnId txnId, RoutingKey k)
    {
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Command c = LocalCommands.get(store, txnId);
            if (c != null && c.participants() != null && c.participants().owns().contains(k)) return store;
        }
        return null;
    }

    void close(Recovery r)
    {
        r.closed = true;
        Set<Id> q = new TreeSet<>(r.heard);
        if (r.answered.containsKey(r.coordinator) && !r.heard.isEmpty()) q.add(r.coordinator);
        if (q.isEmpty()) return;
        // (whether the recovery must infer X's fast path: X at most pre-accepted at every member of Q, so that no
        //  accepted or decided state of X settles it; the rows are counted again with the suffix INFER)
        inferring = true;
        for (Id n : q)
            for (Map<TxnId, St> s : r.answered.getOrDefault(n, Map.of()).values())
            {
                St xs = s.get(r.txnId);
                if (xs != null && xs.knownBeyondPreAccept()) inferring = false;
            }
        count("recoveries with Q");
        TxnId x = r.txnId;
        Map<RoutingKey, Set<String>> perKey = new TreeMap<>();
        boolean any = false;
        for (RoutingKey k : keys(r.route))
        {
            List<Map<TxnId, St>> qk = new ArrayList<>();
            for (Id n : q)
            {
                Map<TxnId, St> s = r.answered.getOrDefault(n, Map.of()).get(k);
                if (s != null) qk.add(s);
            }
            if (qk.isEmpty()) continue;
            Set<String> labels = new TreeSet<>();
            Set<TxnId> others = new TreeSet<>();
            for (Map<TxnId, St> s : qk) others.addAll(s.keySet());
            others.remove(x);
            for (TxnId y : others)
            {
                any = true;
                labels.addAll(classify(r, x, y, k, qk, others));
            }
            perKey.put(k, labels);
        }
        if (any) count("recoveries with a conflicting transaction at Q");
        if (perKey.size() >= 2)
        {
            count("B10 multi-key recoveries with relations");
            if (new HashSet<>(perKey.values()).size() > 1) count("B10 relations differ across keys");
        }
        inferring = false;
    }

    /** @return the B-labels of (R, Y, k), counted once each */
    Set<String> classify(Recovery r, TxnId x, TxnId y, RoutingKey k, List<Map<TxnId, St>> qk, Set<TxnId> others)
    {
        Set<String> rows = new LinkedHashSet<>();
        boolean xEarlier = x.compareTo(y) < 0;
        TxnId e = xEarlier ? x : y, l = xEarlier ? y : x;
        // (only conflicting pairs: L's kind witnesses E's, or E's L's; e.g. two reads never do)
        boolean lWitnessesE = l.witnesses(e), eWitnessesL = e.witnesses(l);
        if (!lWitnessesE && !eWitnessesL)
        {
            count("pairs (R,Y,k) not conflicting (by kind), skipped");
            return new TreeSet<>();
        }
        rows.add(xEarlier ? "pairs (R,Y,k): X = E (Y later)" : "pairs (R,Y,k): X = L (Y earlier)");
        int decided = 0, members = qk.size();
        boolean decidedNotWitnessing = false, decidedUnknown = false, anyDecided = false, anyInvalidated = false;
        boolean acceptedNotWitnessing = false, acceptedWitnessing = false, beyondPreAccept = false, known = false;
        boolean acceptedAboveWithDep = false, acceptedAboveWithoutDep = false, acceptedAboveUnknown = false, committedAboveWithoutDep = false, committedUnstable = false, stable = false, inversion = false, bridge = false;
        for (Map<TxnId, St> s : qk)
        {
            St ys = s.get(y);
            if (ys == null) continue;
            if (ys.status != Status.NotDefined) known = true;
            if (ys.knownBeyondPreAccept()) beyondPreAccept = true;
            if (ys.decided())
            {
                ++decided; anyDecided = true;
                Boolean w = ys.witnesses(x);
                if (w == null) decidedUnknown = true;
                else if (!w) decidedNotWitnessing = true;
            }
            if (ys.invalidated()) anyInvalidated = true;
            if (ys.accepted() && ys.executeAt != null)
            {
                Boolean w = ys.witnesses(x);
                if (xEarlier && ys.executeAt.compareTo(x) > 0) { if (Boolean.FALSE.equals(w)) acceptedNotWitnessing = true; }
                if (xEarlier && Boolean.TRUE.equals(w)) acceptedWitnessing = true;
                if (!xEarlier && ys.executeAt.compareTo(x) > 0) { if (w == null) acceptedAboveUnknown = true; else if (w) acceptedAboveWithDep = true; else acceptedAboveWithoutDep = true; }
            }
            if (ys.status == Status.Committed && ys.executeAt != null && !xEarlier && ys.executeAt.compareTo(x) > 0)
            {
                Boolean w = ys.witnesses(x);
                if (w == null) acceptedAboveUnknown = true; else if (w) acceptedAboveWithDep = true; else committedAboveWithoutDep = true;
            }
            if (ys.status == Status.Committed) committedUnstable = true;
            if (ys.status.compareTo(Status.Stable) >= 0 && ys.status.compareTo(Status.Applied) <= 0) stable = true;
            if (!xEarlier && !ys.invalidated() && (ys.accepted() || ys.decided()) && ys.executeAt != null && ys.executeAt.compareTo(x) > 0) inversion = true;
            // B9: a bridge Z on k between E and L
            St ls = s.get(l);
            if (ls != null && ls.deps != null && !ls.deps.contains(e))
                for (TxnId z : others)
                {
                    if (z.equals(y) || z.compareTo(e) <= 0 || z.compareTo(l) >= 0 || !ls.deps.contains(z)) continue;
                    St zs = s.get(z);
                    if (zs != null && zs.deps != null && zs.deps.contains(e)) bridge = true;
                }
        }
        if (xEarlier && !lWitnessesE) rows.add("   L's kind does not witness E's");
        else if (xEarlier)
        {
            if (decidedNotWitnessing) rows.add(decided == members ? "B1 L decided at all of Q_k, not witnessing E" : "B1 L decided at part of Q_k, not witnessing E");
            else if (anyDecided && !decidedUnknown) rows.add("B2 L decided at Q_k, witnessing E");
            if (!anyDecided)
            {
                if (acceptedNotWitnessing) rows.add("B3 L accepted ts>t0(E), not witnessing E, undecided at Q_k");
                else if (acceptedWitnessing) rows.add("   L accepted, witnessing E, undecided at Q_k");
                else if (known && !beyondPreAccept && !anyInvalidated) rows.add("   L pre-accepted at most at Q_k");
                else if (!known) rows.add("   L unknown at Q_k");
            }
            if (y.hasPrivilegedCoordinator())
            {
                Node coord = nodes.get(y.node);
                DelayedCommandStore store = coord == null ? null : storeOwning(coord, y, k);
                Command c = store == null ? null : LocalCommands.get(store, y);
                if (c != null && c.status().compareTo(Status.PreAccepted) >= 0)
                {
                    Boolean w = stateOf(c, k).witnesses(x);
                    if (w == null) rows.add("B6 L privileged, its coordinator's deps unknown");
                    else if (!w) rows.add("B6 L privileged, its coordinator's deps lack E");
                }
            }
        }
        else
        {
            if (!eWitnessesL) { acceptedAboveWithDep = false; acceptedAboveWithoutDep = false; committedAboveWithoutDep = false; rows.add("   E's kind does not witness L's"); }
            if (acceptedAboveWithDep) rows.add("B4a E accepted or committed (unstable) ts'>t0(L), deps hold L");
            if (acceptedAboveWithoutDep) rows.add("B4b E accepted ts'>t0(L), deps lack L");
            if (committedAboveWithoutDep) rows.add("   E committed (unstable) ts'>t0(L), deps lack L");
            if (acceptedAboveUnknown) rows.add("   E accepted or committed ts'>t0(L), deps unknown");
            if (stable) rows.add("B5s E stable at Q_k");
            if (committedUnstable) rows.add("   E committed, not stable, at Q_k");
            if (anyInvalidated) rows.add("B5i E invalidated at Q_k");
            if (!anyDecided && !anyInvalidated && !beyondPreAccept) rows.add(known ? "   E pre-accepted at most at Q_k" : "   E unknown at Q_k");
            if (inversion) rows.add("B8 inversion: E's executeAt > t0(L) at Q_k");
        }
        if (!anyDecided && !anyInvalidated)
        {
            // B7: a recovery of Y began before R's close and some replica answered it with X undecided
            for (Recovery other : recoveries)
            {
                if (other == r || !other.txnId.equals(y)) continue;
                boolean sawUndecided = false;
                for (Map<RoutingKey, Map<TxnId, St>> byK : other.answered.values())
                    for (Map<TxnId, St> s : byK.values())
                    {
                        St xs = s.get(x);
                        if (xs != null && !xs.decided() && !xs.invalidated()) sawUndecided = true;
                    }
                if (sawUndecided) { rows.add("B7 crossed: recovery of Y saw X undecided, Y undecided at Q_k"); break; }
            }
        }
        if (bridge && lWitnessesE) rows.add("B9 bridge E<Z<L: L witnesses Z not E, Z witnesses E");
        for (String row : rows) count(row);
        Set<String> labels = new TreeSet<>();
        for (String row : rows) if (row.startsWith("B")) labels.add(row.substring(0, row.indexOf(' ')));
        return labels;
    }

    void finish()
    {
        for (Recovery r : recoveries)
            if (!r.closed) close(r);
    }

    /*
     * The tool
     */

    static final class Arm
    {
        final String name, params;
        final List<ScenarioOptions> options;
        long runs, cpuNanos;
        final Map<String, Long> counts = new TreeMap<>(), runsWith = new TreeMap<>(), outcomes = new TreeMap<>();
        final long[] branches = new long[accord.api.BranchEventListener.Branch.values().length];

        Arm(String name, String params, List<ScenarioOptions> options)
        {
            this.name = name;
            this.params = params;
            this.options = options;
        }
    }

    public static void main(String[] args)
    {
        String configs = "@control", armsText = "base=";
        long runs = Long.MAX_VALUE, seed = 0x3C7E0000L;
        double seconds = Double.POSITIVE_INFINITY;
        Map<String, String> sharedArgs = new LinkedHashMap<>();
        sharedArgs.put("-keys", "1"); sharedArgs.put("-ops", "1-2"); sharedArgs.put("-rf", "5,5,5,7");
        sharedArgs.put("-electorates", "0.7"); sharedArgs.put("-votes", "0.5"); sharedArgs.put("-gates", "0.3");
        for (int i = 0 ; i < args.length ; i += 2)
        {
            switch (args[i])
            {
                case "-config": case "-configs": configs = args[i + 1]; break;
                case "-runs": runs = Long.parseLong(args[i + 1]); break;
                case "-seconds": seconds = Double.parseDouble(args[i + 1]); break;
                case "-seed": seed = Long.decode(args[i + 1]); break;
                case "-arms": armsText = args[i + 1]; break;
                default: sharedArgs.put(args[i], args[i + 1]);
            }
        }
        StringBuilder shared = new StringBuilder();
        for (Map.Entry<String, String> e : sharedArgs.entrySet()) shared.append(' ').append(e.getKey()).append(' ').append(e.getValue());
        List<FaultBench.Config> cfgs = new ArrayList<>();
        for (String name : configs.split(","))
        {
            if (name.equals("@control")) { for (FaultBench.Config cfg : FaultBench.CONFIGS.values()) if (cfg.group == FaultBench.Group.CONTROL) cfgs.add(cfg); }
            else cfgs.add(FaultBench.config(name));
        }
        for (FaultBench.Config cfg : cfgs)
            if (cfg.group != FaultBench.Group.CONTROL || !cfg.faults.isEmpty())
                throw new IllegalArgumentException("RelationCensus runs control configurations only: " + cfg.name);
        List<Arm> arms = new ArrayList<>();
        for (String spec : armsText.split("\\|"))
        {
            int eq = spec.indexOf('=');
            String name = eq < 0 ? spec : spec.substring(0, eq), params = eq < 0 ? "" : spec.substring(eq + 1).trim();
            String armShared = "";
            int semi = params.indexOf(';');
            if (semi >= 0) { armShared = " " + params.substring(semi + 1).trim(); params = params.substring(0, semi).trim(); }
            List<ScenarioOptions> options = new ArrayList<>();
            for (FaultBench.Config cfg : cfgs)
                options.add(ScenarioOptions.fromArgs(shared + armShared + (cfg.options == null ? "" : " " + cfg.options) + " -director schedule" + (params.isEmpty() ? "" : " -schedule-params " + params)));
            arms.add(new Arm(name, params + armShared, options));
        }
        StringBuilder names = new StringBuilder();
        for (FaultBench.Config cfg : cfgs) names.append(names.length() == 0 ? "" : ",").append(cfg.name);
        System.out.printf("RELATION-CENSUS configs %s (run i: configuration i mod %d), shared%s, seed 0x%X, %d arm(s)%n", names, cfgs.size(), shared, seed, arms.size());
        long nextReport = System.nanoTime() + 600_000_000_000L;
        for (long i = 0 ; i < runs ; ++i)
        {
            boolean all = true;
            for (Arm arm : arms) all &= arm.cpuNanos / 1e9 >= seconds;
            if (all) break;
            int ci = (int) (i % cfgs.size());
            cfgs.get(ci).apply();
            for (Arm arm : arms)
                if (arm.cpuNanos / 1e9 < seconds) run(arm, ci, seed + i);
            if (System.nanoTime() > nextReport)
            {
                nextReport = System.nanoTime() + 600_000_000_000L;
                print(arms, false);
            }
        }
        print(arms, true);
    }

    static void run(Arm arm, int ci, long seed)
    {
        Genome genome = Genome.random(seed, arm.options.get(ci));
        DirectedBurn.Result r = new DirectedBurn.Result();
        r.hashDecisions = false;
        RelationCensus[] census = new RelationCensus[1];
        java.util.function.BiConsumer<DirectedSimulation, DirectedBurn.Result> prior = r.onAttach;
        r.onAttach = (simulation, result) -> {
            if (prior != null) prior.accept(simulation, result);
            census[0] = new RelationCensus(simulation.nodes());
            simulation.network().addListener(census[0]);
        };
        long[] before = Coverage.BRANCHES.clone();
        String outcome = FaultBench.outcome(genome, r);
        for (int b = 0 ; b < before.length ; ++b) arm.branches[b] += Coverage.BRANCHES[b] - before[b];
        arm.outcomes.merge(outcome, 1L, Long::sum);
        arm.runs++;
        arm.cpuNanos += r.cpuNanos;
        if (census[0] == null) return;
        census[0].finish();
        for (Map.Entry<String, Long> e : census[0].run.entrySet())
        {
            arm.counts.merge(e.getKey(), e.getValue(), Long::sum);
            arm.runsWith.merge(e.getKey(), 1L, Long::sum);
        }
    }

    static void print(List<Arm> arms, boolean last)
    {
        System.out.printf("%n%s%n", last ? "RELATION-CENSUS final" : "RELATION-CENSUS progress");
        for (Arm arm : arms)
        {
            double hours = arm.cpuNanos / 3.6e12;
            System.out.printf("ARM %s [%s]: %d runs, %.3f CPU-h of runs, %.1f runs/s, outcomes %s%n", arm.name, arm.params, arm.runs, hours, arm.runs / (arm.cpuNanos / 1e9), arm.outcomes);
            System.out.printf("  %-76s %8s %7s %-24s %-24s%n", "relation (once per recovery, other transaction, key)", "count", "runs", "runs with, per run (95%)", "runs per CPU-h (95%)");
            List<String> rows = new ArrayList<>();
            for (String row : ROWS) rows.add(row);
            for (String row : ROWS) rows.add(row + INFER);
            for (String row : rows)
            {
                long count = arm.counts.getOrDefault(row, 0L), with = arm.runsWith.getOrDefault(row, 0L);
                if (row.endsWith(INFER) && count == 0) continue;
                double[] w = RarePanel.wilson(with, arm.runs), p = RarePanel.poisson(with);
                System.out.printf("  %-76s %8d %7d %.2e [%.1e,%.1e] %8.1f [%.1f,%.1f]%n", row, count, with, (double) with / Math.max(1, arm.runs), w[0], w[1],
                                  with / Math.max(hours, 1e-9), p[0] / Math.max(hours, 1e-9), p[1] / Math.max(hours, 1e-9));
            }
            StringBuilder branches = new StringBuilder("  reply branches:");
            for (accord.api.BranchEventListener.Branch b : accord.api.BranchEventListener.Branch.values())
                if ((b.name().startsWith("RECOVER_REPLY_") || b.name().startsWith("RECOVER_AWAIT_REPLY_")) && arm.branches[b.ordinal()] > 0)
                    branches.append(' ').append(b.name().substring("RECOVER_".length())).append('=').append(arm.branches[b.ordinal()]);
            System.out.println(branches);
        }
    }
}
