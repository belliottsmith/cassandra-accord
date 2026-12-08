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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.function.IntSupplier;
import java.util.function.LongFunction;
import javax.annotation.Nullable;

import accord.api.ReplicaEventListener;
import accord.impl.basic.DelayedCommandStores.DelayedCommandStore;
import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Accept;
import accord.messages.Apply;
import accord.messages.Await;
import accord.messages.BeginRecovery;
import accord.messages.BeginRecovery.RecoverOk;
import accord.messages.BeginRecovery.RecoverReply;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.RecoverAwait;
import accord.messages.RecoverAwait.RecoverAwaitOk;
import accord.messages.Reply;
import accord.messages.Request;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.LatestDeps;
import accord.primitives.Participants;
import accord.primitives.Routable;
import accord.primitives.Status;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topology;

import static accord.primitives.Routables.Slice.Minimal;

/**
 * A local conformance oracle for recovery (plans/tracks/B-rules.md): checks, as they happen, that each replica's reply
 * to BeginRecovery and each recovery coordinator's decision follow the protocol's rules, given the state the replicas
 * hold and the replies the network shows. A deviation is reported when it happens, whether or not it is harmful.
 *
 * The rules (paper: protocol/imdea-accord/osdi26/code/alg_recovery.tex, the newer of the two pseudocode versions;
 * "l." cites its lines), in the forms checked here, chosen to be implied by both the paper and the implementation's
 * permitted divergences (phase trumps ballot, privileged coordinators, PreCommitted, per-key deps):
 *  - replies (computed from the replica's local state when it replies, and when the request was delivered; a
 *    command counts only if it qualifies in both, so that local work interleaved with the reply cannot mislead us):
 *    - {@link Rule#RR1_PROMISE}: a replica joins ballot b only if it has not promised a higher one (l.21);
 *    - {@link Rule#RR3_SUPERSEDING}: if a conflicting transaction supersedes the one recovered (Definition 1: committed
 *      or stable with ts > t0 and not depending on it; or accepted with t0' > t0 and not depending on it) the reply
 *      must reject the fast path (l.34-35, 49);
 *    - {@link Rule#RR4_WAIT}: a conflicting transaction accepted with t0' < t0 < ts' (Definition 2, l.39-41) must be
 *      reported to be waited for (or its decision reported as known), unless the reply rejects;
 *    - {@link Rule#RR5_VOTE}: a pre-accepted replica reports the timestamp it voted in its PreAcceptOK (l.42, l.51),
 *      for transactions without a privileged coordinator;
 *    - {@link Rule#RR8_OPTIMISED_WAIT}: the optimised W (l.41): a conflicting earlier transaction (t0' < t0) whose
 *      definition is known and which is pre-accepted must be reported to be waited for (or its
 *      decision reported as known), unless the reply rejects; checked only where either transaction has a privileged
 *      coordinator. Elsewhere the implementation waits only for the unoptimised W (B-rules.md Open question 1:
 *      observed as case C-rr-7), and for earlier accepted transactions (any) only if ts' > t0 (RR4's W).
 *  - decisions (the first Accept, NotAccept, Commit, CommitInvalidate or Apply a recovery sends at its ballot):
 *    - {@link Rule#RD0_QUORUM}: a recovery decides only once it has a recovery quorum of replies (l.59);
 *    - {@link Rule#RD1_VALUE}: a reply in U (the maximum accepted ballot, l.61-63) or (implementation's order) of the
 *      highest phase that has committed, stabilised or accepted a value determines the decision (l.67-85);
 *    - {@link Rule#RD2_FAST_PATH}: with only pre-accepted replies, the recovery proposes t0 only if no reply rejects,
 *      the privileged coordinator did not reply (l.88), and the fast path condition holds in every shard (l.94, with
 *      l.97-100's unwitnessed coordinators counted as rejects); and (unprivileged only) it invalidates only if one of
 *      these fails or a transaction it awaited may supersede it (l.120);
 *    - {@link Rule#RD3_WAITS}: before proposing t0, every reported potentially superseding transaction has been
 *      committed somewhere without superseding (l.116-131).
 *  - RecoverAwait replies (the replica answers l.116-131's wait for the recovery coordinator; checked once local work
 *    has drained after the reply, at the replying replica's stores that own the awaited transaction in the request's
 *    scope):
 *    - {@link Rule#RA1_AWAIT_SUPERSEDED}: an Accept only if no decided record there shows the awaited transaction
 *      superseding (l.120: not noop, ts' > t0, the recovered transaction not in its deps);
 *    - {@link Rule#RA2_AWAIT_STABLE}: for W proper (an earlier transaction, t0' < t0, in the simple wait; not WP's members,
 *      which l.109 adds at ballot 0), an Accept that rests on the deps clause (ts' > t0) only once those deps are final
 *      (stable). l.120/126 count a commit only at cbal >= b', the highest ballot reported for it in the recovery quorum
 *      (l.111), as only such commits carry the final deps (proof, Invariant inv:stbl-cmt-ms-t); a RecoverAwait request
 *      does not carry b', so a replica can know its commit qualifies only once it is stable (and the implementation,
 *      preferring phase over ballot, notes in Recover that it must wait for Stable deps for this reason). It protects the proof of
 *      Invariant inv:stbl-ms-t (stable deps of a slow-path transaction include every conflicting proposal with a lower
 *      timestamp), case (c), slow path, "q sends RecoverOK after AcceptOK".
 *
 * Opt-in (-conformance true); it draws nothing from any random stream, so runs are unchanged without it (and with it,
 * but for its detections). The recovery coordinator's own reply is delivered locally, so is observed through
 * {@link ReplicaEventListener#onLocalRequest}/{@link ReplicaEventListener#onLocalReply}.
 */
public class RecoveryConformance implements DirectedNetwork.Listener, Oracle, ReplicaEventListener
{
    public static class Violation extends AssertionError
    {
        public final Rule rule;

        public Violation(Rule rule, String message)
        {
            super(rule + ": " + message);
            this.rule = rule;
        }
    }

    public enum Rule
    {
        RR1_PROMISE, RR3_SUPERSEDING, RR4_WAIT, RR5_VOTE, RR6_COORD_REJECTS, RR7_REJECT_NOT_FAST,
        /** written to close the gap that {@code privileged-skip-earlier-wait} showed (B-rules.md, increment 5) */
        RR8_OPTIMISED_WAIT(Provenance.FAULT, "privileged-skip-earlier-wait"),
        RD0_QUORUM, RP1_PRIVILEGED_COORDINATOR, RD1_VALUE, RD2_FAST_PATH, RD3_WAITS, RD4_DEPS,
        NP1_SLOW_PROPOSAL, NP2_FAST_COMMIT, NP3_ACCEPT_QUORUM, NP4_PREACCEPT_ORDER,
        /** a RecoverAwait Accept contradicting the replica's decided record of the awaited transaction (l.120, l.126) */
        RA1_AWAIT_SUPERSEDED,
        /**
         * a RecoverAwait Accept for an earlier awaited transaction whose deps are committed but not yet stable (l.111,
         * l.126's ballot clause, which the request cannot carry); asked for after Track U's diagnosis of
         * {@code recover-await-committed} (U-achievability.md R6)
         */
        RA2_AWAIT_STABLE(Provenance.FAULT, "recover-await-committed"),
        /**
         * a Commit at t0 carrying as stable a dep its Accept did not propose (the medium path's dep^+, osdi26
         * medium-path.tex; PathConformance#checkDepsPlus); from the paper, but written after Track BC's funnel for
         * {@code propose-no-mark-unstable} showed the gap (B-rules.md Open question 9), so FAULT as RR8 and RA2
         */
        NP5_DEPS_PLUS(Provenance.FAULT, "propose-no-mark-unstable"),
        /**
         * NP5's rule extended to privileged transactions without the medium path (NoMediumPath with a privileged fast
         * path, a combination the paper does not have: its optimised protocol has both): a Commit at t0 after an Accept
         * at its ballot must not carry as a dep one the Accept did not propose, since the implementation has no dep^+ for
         * them and recovery's S then counts the transaction as a witness (the 0x5F4016C6 finding, B-rules.md Results
         * "Gen-6 control failure"). Only with {@link ScenarioOptions#depsPlusNoMediumPath}; written after a found bug,
         * not an injected fault, so GENERAL
         */
        NP6_DEPS_PLUS_NO_MEDIUM_PATH,
        /** not a rule: an observation made fatal with {@code -Daccord.directed.conformanceFatal=<name>,...} (diagnosis only) */
        OBSERVATION_MADE_FATAL(Provenance.DIAGNOSIS, null);

        public final Provenance provenance;
        /** for {@link Provenance#FAULT}, the known fault that motivated it */
        public final @Nullable String motivatedBy;

        Rule() { this(Provenance.GENERAL, null); }
        Rule(Provenance provenance, @Nullable String motivatedBy)
        {
            this.provenance = provenance;
            this.motivatedBy = motivatedBy;
        }
    }

    /**
     * Where an oracle feature comes from (the user, 2026-11-29): {@link #GENERAL}, derived generally from the protocol's
     * pseudocode and proofs (rules tables of B-rules.md, worked through handler by handler), or {@link #FAULT}, motivated
     * by a specific known fault (a rule written after a fault showed the gap). With {@link ScenarioOptions#hardOracles}
     * the FAULT ones are off (their violations are only observed, as "hard:RULE"), so that benchmarks can confirm
     * which faults are found without tuned oracle assistance. Other oracles' features are tagged where they are
     * ({@link ReplicaAgreement#checkRejected}, {@link MaxConflictOracle}).
     */
    public enum Provenance { GENERAL, FAULT, DIAGNOSIS }

    /**
     * Counts across runs (single threaded simulations only, as {@link Coverage}): per rule, the number of times it was
     * checked, skipped as out of scope or undeterminable, and violated; and observations that are not rules
     */
    static final long[] CHECKED = new long[Rule.values().length], SKIPPED = new long[Rule.values().length], VIOLATED = new long[Rule.values().length];
    static final Map<String, Long> OBSERVED = new LinkedHashMap<>();
    static final Map<String, String> OBSERVED_EXAMPLE = new LinkedHashMap<>();

    public static String summary()
    {
        StringBuilder sb = new StringBuilder();
        for (Rule rule : Rule.values())
            sb.append(rule).append(" checked=").append(CHECKED[rule.ordinal()]).append(" skipped=").append(SKIPPED[rule.ordinal()]).append(" violated=").append(VIOLATED[rule.ordinal()]).append('\n');
        OBSERVED.forEach((k, v) -> sb.append("observed ").append(k).append('=').append(v).append(" e.g. ").append(OBSERVED_EXAMPLE.get(k)).append('\n'));
        return sb.toString();
    }

    /** the paper's phases, as the implementation's statuses map onto them */
    enum Phase
    {
        NONE, PREACCEPT, ACCEPT, ACCEPT_NOOP, PRECOMMIT, COMMIT, STABLE, INVALIDATED, TRUNCATED;

        static Phase of(Status status)
        {
            switch (status)
            {
                default: throw new AssertionError(status);
                case NotDefined: return NONE;
                case PreAccepted: return PREACCEPT;
                case AcceptedInvalidate: return ACCEPT_NOOP;
                case AcceptedMedium: case AcceptedSlow: return ACCEPT;
                // the implementation's PreCommitted knows executeAt but not deps (not the paper's precommit)
                case PreCommitted: return PRECOMMIT;
                case Committed: return COMMIT;
                case Stable: case PreApplied: case Applied: return STABLE;
                case Truncated: return TRUNCATED;
                case Invalidated: return INVALIDATED;
            }
        }

        boolean isDecided() { return this == PRECOMMIT || this == COMMIT || this == STABLE; }
    }

    /** what a store holds of a transaction, as far as the rules need it */
    static final class Fact
    {
        final TxnId txnId;
        final Phase phase;
        final @Nullable Timestamp executeAt;
        /** whether its (proposed, committed or stable) deps contain the recovered transaction, for any key; null if unknown */
        final @Nullable Boolean depends;
        /** the keys at which its deps contain the recovered transaction, and the keys its deps cover; null if unknown */
        final @Nullable Participants<?> depKeys, depCovering;
        /** whether its deps contain the recovered transaction as a stable (not UNSTABLE, i.e. not only Accept-round) dep for all its keys */
        final boolean stableDep;
        final boolean defined;
        final @Nullable Participants<?> owns;
        /** for diagnosis only */
        final @Nullable accord.primitives.PartialDeps deps;

        Fact(TxnId txnId, Command command, TxnId recovering)
        {
            this.deps = command.partialDeps();
            this.txnId = txnId;
            this.phase = Phase.of(command.status());
            this.executeAt = command.executeAt();
            this.depends = command.partialDeps() == null ? null : command.partialDeps().contains(recovering);
            this.depKeys = depends == null ? null : depends ? command.partialDeps().participants(recovering) : Participants.empty(recovering);
            this.depCovering = command.partialDeps() == null ? null : command.partialDeps().covering;
            this.stableDep = depends != null && depends && command.partialDeps().isStableDep(recovering, depKeys);
            this.defined = command.known().isDefinitionKnown();
            this.owns = command.participants() == null ? null : command.participants().owns();
        }

        boolean same(Fact that)
        {
            return that != null && phase == that.phase && Objects.equals(executeAt, that.executeAt) && Objects.equals(depends, that.depends) && Objects.equals(depKeys, that.depKeys) && defined == that.defined;
        }

        @Override
        public String toString()
        {
            return txnId + ":" + phase + "@" + executeAt + (depends == null ? "" : depends ? "+dep" : "-dep");
        }

        String detail()
        {
            return this + "{owns " + owns + ", deps " + deps + "}";
        }
    }

    /** the facts of each store of a node (by store id) about every transaction it holds, at some moment */
    static Map<Integer, Map<TxnId, Fact>> facts(Node node, TxnId recovering)
    {
        Map<Integer, Map<TxnId, Fact>> result = new HashMap<>();
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Map<TxnId, Fact> facts = new HashMap<>();
            store.unsafeCommands().forEach((txnId, global) -> {
                Command command = global.value();
                if (command != null)
                    facts.put(txnId, new Fact(txnId, command, recovering));
            });
            result.put(store.id(), facts);
        }
        return result;
    }

    static boolean isPlain(TxnId txnId)
    {
        return txnId.is(Routable.Domain.Key) && (txnId.is(Txn.Kind.Read) || txnId.is(Txn.Kind.Write));
    }

    /** one recovery attempt: a ballot's BeginRecovery round, its replies as its coordinator received them, and its decision */
    static final class Recovery
    {
        final TxnId txnId;
        final Ballot ballot;
        @Nullable BeginRecovery request;
        /** the replies received, in order, until a recovery quorum was reached (as the coordinator's tracker counts) */
        final LinkedHashMap<Id, RecoverReply> quorum = new LinkedHashMap<>();
        boolean quorumReached, preempted, decided;
        /** each replica's facts when the request was delivered to it */
        final Map<Id, Map<Integer, Map<TxnId, Fact>>> pre = new HashMap<>();
        final Map<Id, Ballot> prePromised = new HashMap<>();
        /** Open question 3: later privileged transactions a replica pre-accepted (voting later than their t0) whose coordinator's deps lack us, but did not report as WP, by the replicas that omitted them */
        final Map<TxnId, java.util.Set<Id>> unreportedWp = new HashMap<>();

        Recovery(TxnId txnId, Ballot ballot)
        {
            this.txnId = txnId;
            this.ballot = ballot;
        }

        Id coordinator() { return ballot.node; }
    }

    static final class Key
    {
        final TxnId txnId;
        final Object other;

        Key(TxnId txnId, Object other)
        {
            this.txnId = txnId;
            this.other = other;
        }

        @Override public boolean equals(Object o) { return o instanceof Key && txnId.equals(((Key) o).txnId) && other.equals(((Key) o).other); }
        @Override public int hashCode() { return txnId.hashCode() * 31 + other.hashCode(); }
    }

    final ProtocolModel model;
    final DirectedNetwork network;
    final Map<Id, Node> nodes;
    final LongFunction<Topology> topologies;
    /** the number of epochs the run has (the rules are checked in a single epoch only) */
    final IntSupplier epochs;
    final OracleStats stats;
    final Map<Key, Recovery> recoveries = new HashMap<>();
    /** the timestamp of the last PreAcceptOK each replica sent for each transaction (by txnId and replica) */
    final Map<Key, Timestamp> preAccepted = new HashMap<>();
    @Nullable Violation violation;
    /**
     * Track C's quorum-intersection cases at minimum size (plans/tracks/C-coverage.md, C-qi-*), against the ground
     * truth of votes cast (whether or not delivered), per shard of the recovery:
     *  - C-qi-1: the original PreAccept's t0 votes from electors form a fast quorum, and Q meets them in the fewest
     *    nodes possible given the sizes (|Q n S| + |F n S| - |S|); C-qi-2: the original coordinator is among them;
     *  - C-qi-3: Q contains a non-elector of the shard (so fewer of Q's replies can speak for the fast path);
     *  - C-qi-4: some Accept round's acceptances form a quorum in every shard, and Q meets them in exactly one node;
     *    C-qi-4u: that node's reply is at the maximum accepted ballot (it is in U);
     *  - C-qi-5: an earlier recovery of the same transaction had a quorum meeting this one in exactly one node.
     */
    private void intersectionCases(Recovery recovery)
    {
        TxnId txnId = recovery.txnId;
        ProtocolModel.TxnState txn = model.get(txnId);
        List<Shard> shards = shards(recovery);
        if (txn == null || shards.isEmpty())
            return;
        java.util.Set<Id> q = recovery.quorum.keySet();

        ProtocolModel.PhaseState preAccept = txn.get(Ballot.ZERO, ProtocolModel.Phase.PRE_ACCEPT);
        if (preAccept != null)
        {
            java.util.Set<Id> fast = new java.util.TreeSet<>(preAccept.sentFastVotes);
            List<PathConformance.Vote> own = path.votes.get(txnId.node);
            if (own != null) for (PathConformance.Vote v : own) if (v.txnId.equals(txnId) && v.witnessedAt.equals(txnId)) fast.add(txnId.node);
            for (Shard shard : shards)
            {
                int qs = 0, fs = 0, both = 0;
                boolean nonElector = false, coordinatorCommon = false;
                for (Id id : shard.nodes)
                {
                    boolean inQ = q.contains(id), inF = fast.contains(id) && shard.isInFastPath(id);
                    if (inQ) ++qs;
                    if (inF) ++fs;
                    if (inQ && inF) { ++both; coordinatorCommon |= id.equals(txnId.node); }
                    if (inQ && !shard.isInFastPath(id)) nonElector = true;
                }
                if (nonElector) observeCase("case:C-qi-3", txnId.toString());
                if (fs >= shard.fastQuorumSize(txnId) && both == Math.max(0, qs + fs - shard.nodes.size()))
                {
                    observeCase("case:C-qi-1", txnId.toString());
                    if (coordinatorCommon) observeCase("case:C-qi-2", txnId.toString());
                }
            }
        }

        Ballot bmax = Ballot.ZERO;
        for (RecoverReply reply : recovery.quorum.values())
            if (reply instanceof RecoverOk && ((RecoverOk) reply).accepted.compareTo(bmax) > 0) bmax = ((RecoverOk) reply).accepted;
        for (Ballot ballot : txn.ballots())
        {
            ProtocolModel.PhaseState accept = txn.get(ballot, ProtocolModel.Phase.ACCEPT);
            if (accept == null || accept.sentOk.isEmpty())
                continue;
            java.util.Set<Id> acceptors = new java.util.TreeSet<>(accept.sentOk);
            acceptors.add(accept.coordinator()); // lenient: its own acceptance is local
            boolean quorum = true, single = true;
            Id common = null;
            for (Shard shard : shards)
            {
                int count = 0, inQ = 0;
                for (Id id : shard.nodes)
                {
                    if (!acceptors.contains(id)) continue;
                    ++count;
                    if (q.contains(id)) { ++inQ; common = id; }
                }
                quorum &= count >= shard.slowQuorumSize;
                single &= inQ == 1;
            }
            if (quorum && single)
            {
                observeCase("case:C-qi-4", txnId.toString());
                RecoverReply reply = recovery.quorum.get(common);
                if (reply instanceof RecoverOk && ((RecoverOk) reply).accepted.equals(bmax) && bmax.equals(ballot)) observeCase("case:C-qi-4u", txnId.toString());
            }
        }

        for (Recovery earlier : recoveries.values())
        {
            if (earlier == recovery || !earlier.txnId.equals(txnId) || !earlier.quorumReached || earlier.ballot.compareTo(recovery.ballot) >= 0)
                continue;
            boolean single = true;
            for (Shard shard : shards)
            {
                int both = 0;
                for (Id id : shard.nodes)
                    if (q.contains(id) && earlier.quorum.containsKey(id)) ++both;
                single &= both == 1;
            }
            if (single) { observeCase("case:C-qi-5", txnId.toString()); break; }
        }
    }

    /** RR7: transactions the original coordinator committed on the fast path, and the first in-scope reply rejecting each */
    final java.util.Set<TxnId> fastCommitted = new java.util.HashSet<>();
    final Map<TxnId, String> fastRejects = new HashMap<>();

    /** RR7: the original coordinator committed txnId on the fast path (StableFastPath at ballot 0, t0) */
    void onFastCommit(TxnId txnId)
    {
        if (!fastCommitted.add(txnId) || !inScope(txnId))
            return;
        String transitive = transitiveFastRejects.get(txnId);
        if (transitive != null)
            observeWrongElisionReject("rr7-elision-reject-after-fast-commit", txnId, txnId + " was committed on the fast path, but " + transitive);
        String reject = fastRejects.get(txnId);
        check(Rule.RR7_REJECT_NOT_FAST);
        if (reject != null)
            fail(Rule.RR7_REJECT_NOT_FAST, txnId + " was committed on the fast path, but " + reject);
    }

    /**
     * RR7 (Props prop:cond-S, prop:coord-reject): a reply rejects the fast path only if it cannot have been taken: so
     * the original coordinator must never commit it on the fast path, and the t0 votes cast (whether or not delivered)
     * must never form a fast quorum in every shard of its route (checked either way round, as votes and commits arrive)
     */
    void onRejectFastPath(TxnId txnId, @Nullable FullRoute<?> route, String reject)
    {
        fastRejects.putIfAbsent(txnId, reject);
        if (route != null) rejectRoutes.putIfAbsent(txnId, route);
        check(Rule.RR7_REJECT_NOT_FAST);
        if (fastCommitted.contains(txnId))
            fail(Rule.RR7_REJECT_NOT_FAST, txnId + " was committed on the fast path, but " + reject);
        else if (route != null && fastQuorumVoted(txnId, route))
        {
            if (invalidationChosenAtAnyBallot(txnId))
                observeCase("rr7-votes-after-invalidation", txnId + " has a fast quorum of t0 votes in every shard " + votesOf(txnId, route) + ", but its invalidation had been chosen; " + reject);
            else
                fail(Rule.RR7_REJECT_NOT_FAST, txnId + " has a fast quorum of t0 votes in every shard " + votesOf(txnId, route) + ", but " + reject);
        }
    }

    /**
     * RR7 (b) holds only while the transaction may still commit t0: a fast quorum of t0 votes forces any later
     * conflicting transaction to witness it (quorum intersection, Prop. prop:cond-S's argument) only as long as its
     * command is not a no-op. Once an invalidation is chosen (a slow quorum of NotAccept OKs at one ballot in every
     * shard, e.g. the original coordinator's own ballot-0 NotAccept after its votes were lost), every recovery adopts
     * the no-op (R l.61-85) and the coordinator can no longer commit at t0 (RR7 (a) still checks that it does not),
     * so later transactions may omit it (R l.34: S's members conflict with its command, which is now noop) and
     * replies may reject. Bench/BC-fp5-scenario, Open question 7.
     */
    private boolean invalidationChosenAtAnyBallot(TxnId txnId)
    {
        ProtocolModel.TxnState txn = model.get(txnId);
        return txn != null && txn.ballots().stream().anyMatch(b -> invalidationChosen(txnId, txn.get(b, ProtocolModel.Phase.NOT_ACCEPT)));
    }

    /** RR7's transitive class: rejects whose every superseding candidate witnesses us through a transaction it depends on */
    final Map<TxnId, String> transitiveFastRejects = new HashMap<>();
    final java.util.Set<TxnId> notDurableAtReject = new java.util.HashSet<>();

    private void observeWrongElisionReject(String what, TxnId txnId, String detail)
    {
        observeCase(what, detail);
        if (notDurableAtReject.contains(txnId))
            observeCase("rr7-elision-wrong-reject-not-durable", "(at the reject, not committed at enough replicas to meet every recovery quorum) " + detail);
    }
    final Map<TxnId, FullRoute<?>> rejectRoutes = new HashMap<>();

    void onRejectFastPathTransitive(TxnId txnId, @Nullable FullRoute<?> route, String reject)
    {
        transitiveFastRejects.putIfAbsent(txnId, reject);
        if (route != null) rejectRoutes.putIfAbsent(txnId, route);
        observe("rr7-elision-reject", reject);
        // the implementation's guard (DependencyElision.IF_DURABLY_COMMITTED): it elides only a durably committed
        // transaction, so every recovery quorum meets a replica that reports it committed (adopted before rejects);
        // recorded at the reply, reported only for rejects shown wrong (a fast commit, or a fast quorum of t0 votes)
        if (route != null && !committedAtQuorumIntersection(txnId, route))
            notDurableAtReject.add(txnId);
        if (fastCommitted.contains(txnId))
            observeWrongElisionReject("rr7-elision-reject-after-fast-commit", txnId, txnId + " was committed on the fast path, but " + reject);
        else if (route != null && fastQuorumVoted(txnId, route))
            observeWrongElisionReject("rr7-elision-reject-with-fast-quorum", txnId, txnId + " has a fast quorum of t0 votes " + votesOf(txnId, route) + ", but " + reject);
    }

    /** whether, in every shard of the route, more than n - recoveryQuorumSize replicas hold txnId committed (or later) to execute */
    private boolean committedAtQuorumIntersection(TxnId txnId, FullRoute<?> route)
    {
        for (Shard shard : topologies.apply(txnId.epoch()).shards())
        {
            if (!route.intersects(shard.range))
                continue;
            int committed = 0;
            for (Id id : shard.nodes)
            {
                Node node = nodes.get(id);
                if (node != null && null != LocalCommands.find(node, txnId, c -> c.hasBeen(accord.primitives.Status.Committed) && !c.hasBeen(accord.primitives.Status.Invalidated)))
                    ++committed;
            }
            if (committed <= shard.nodes.size() - shard.recoveryQuorumSize)
                return false;
        }
        return true;
    }

    /** RR7: a replica voted t0 for txnId; re-check the rejects already seen */
    private void onFastVote(TxnId txnId)
    {
        FullRoute<?> route = rejectRoutes.get(txnId);
        if (route == null || !fastQuorumVoted(txnId, route))
            return;
        String strict = fastRejects.get(txnId), transitive = transitiveFastRejects.get(txnId);
        if (strict != null && invalidationChosenAtAnyBallot(txnId)) observeCase("rr7-votes-after-invalidation", txnId + " gained a fast quorum of t0 votes " + votesOf(txnId, route) + ", but its invalidation had been chosen; " + strict);
        else if (strict != null) fail(Rule.RR7_REJECT_NOT_FAST, txnId + " gained a fast quorum of t0 votes in every shard " + votesOf(txnId, route) + ", but " + strict);
        else if (transitive != null) observeWrongElisionReject("rr7-elision-reject-with-fast-quorum", txnId, txnId + " gained a fast quorum of t0 votes " + votesOf(txnId, route) + ", but " + transitive);
    }

    /** conservative: counts only the t0 votes of electors seen as PreAcceptOKs (a privileged coordinator's implicit vote is not counted) */
    private boolean fastQuorumVoted(TxnId txnId, FullRoute<?> route)
    {
        // t0 votes alone do not make a privileged fast path: it also needs its coordinator to commit itself at ballot
        // 0 (osdi26 N l.69, PreCommit to shardCoords), which it cannot once it has joined a recovery; R l.88-92 then
        // invalidates with a fast quorum of t0 votes cast (medium-path-quorum-fixed -genome -7682223337386248709, even
        // with the coordinator's t0 vote, which its PreAccepts report as hasCoordinatorVote). So (b) is not applied
        if (txnId.hasPrivilegedCoordinator())
            return false;
        boolean any = false;
        for (Shard shard : topologies.apply(txnId.epoch()).shards())
        {
            if (!route.intersects(shard.range))
                continue;
            any = true;
            int votes = 0;
            for (Id id : shard.nodes)
                if (shard.isInFastPath(id) && txnId.equals(preAccepted.get(new Key(txnId, id)))) ++votes;
            if (votes < shard.fastQuorumSize(txnId))
                return false;
        }
        return any;
    }

    private String votesOf(TxnId txnId, FullRoute<?> route)
    {
        StringBuilder out = new StringBuilder();
        for (Shard shard : topologies.apply(txnId.epoch()).shards())
        {
            if (!route.intersects(shard.range))
                continue;
            out.append(shard).append(" fq=").append(shard.fastQuorumSize(txnId)).append(" t0 votes [");
            for (Id id : shard.nodes)
                if (txnId.equals(preAccepted.get(new Key(txnId, id)))) out.append(id).append(' ');
            out.append("] ");
        }
        return out.toString();
    }

    /**
     * RR7: a reply rejects the fast path. The implementation elides from new deps a committed transaction that a later
     * stable write it reports depends on (CommandsForKey, "transitive dependency elision"), so a later transaction may
     * witness us only transitively, and a replica that has not committed us then counts it as superseding (missing).
     * Such rejects rest on the implementation's own argument, not on Prop. prop:cond-S: they are reported separately
     * (observations rr7-elision-*), and RR7 proper covers the rejects that no elision can explain.
     */
    void onReject(Id from, TxnId txnId, @Nullable FullRoute<?> route, @Nullable Map<Integer, Map<TxnId, Fact>> post, String reject)
    {
        if (post == null)
            post = facts(nodes.get(from), txnId);
        // elision needs txnId committed at the eliding replica before the superseding transaction's deps were computed
        if (elisionMayExplain(post, txnId) && LocalCommands.anyMatch(nodes.values(), txnId, c -> c.hasBeen(accord.primitives.Status.Committed) && !c.hasBeen(accord.primitives.Status.Invalidated)))
            onRejectFastPathTransitive(txnId, route, reject);
        else onRejectFastPath(txnId, route, reject);
    }

    /** liberal: some transaction held that may supersede us (accepted or decided, later t0 or executeAt, not a stable dep at all its keys) reaches us transitively */
    boolean elisionMayExplain(Map<Integer, Map<TxnId, Fact>> post, TxnId txnId)
    {
        for (Map<TxnId, Fact> store : post.values())
        {
            for (Fact fact : store.values())
            {
                if (fact.txnId.equals(txnId) || !isPlain(fact.txnId) || fact.phase == Phase.INVALIDATED || fact.phase == Phase.TRUNCATED)
                    continue;
                if (!(fact.phase == Phase.ACCEPT || fact.phase.isDecided()))
                    continue;
                if (!(fact.txnId.compareTo(txnId) > 0 || (fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0)))
                    continue;
                boolean direct = Boolean.TRUE.equals(fact.depends) && fact.stableDep && (fact.owns == null || fact.depKeys == null || fact.owns.without(fact.depKeys).isEmpty());
                if (!direct && witnessesTransitively(post, fact, txnId))
                    return true;
            }
        }
        return false;
    }

    /**
     * whether {@code fact}'s deps reach {@code target} through transactions whose deps contain it, as known at this
     * node (any store) or, failing that, at any node (the replica that elided it may be another one)
     */
    boolean witnessesTransitively(Map<Integer, Map<TxnId, Fact>> facts, Fact fact, TxnId target)
    {
        if (fact.deps == null)
            return false;
        java.util.Set<TxnId> seen = new java.util.HashSet<>();
        java.util.ArrayDeque<TxnId> queue = new java.util.ArrayDeque<>(fact.deps.txnIds());
        while (!queue.isEmpty())
        {
            TxnId next = queue.poll();
            if (next.equals(target) || !seen.add(next) || seen.size() > 1000)
                continue;
            for (Map<TxnId, Fact> store : facts.values())
            {
                Fact dep = store.get(next);
                if (dep == null || dep.deps == null) continue;
                if (Boolean.TRUE.equals(dep.depends)) return true;
                queue.addAll(dep.deps.txnIds());
            }
            for (Node node : nodes.values())
            {
                for (DelayedCommandStore store : LocalCommands.stores(node))
                {
                    Command command = LocalCommands.get(store, next);
                    if (command == null || command.partialDeps() == null) continue;
                    if (command.partialDeps().contains(target)) return true;
                    queue.addAll(command.partialDeps().txnIds());
                }
            }
        }
        return false;
    }

    /**
     * C-qi-6 (Prop. prop:cond-S item 2's proof: q in Q' and Q_f): in some shard of the recovery, the replicas that sent a
     * PreAcceptOK for a superseding transaction and those that voted t0 for the recovered one meet in exactly one node
     * (C-qi-6); or in none, in every shard (C-qi-6z: the fast path is then impossible by counting alone)
     */
    private void supersedingIntersection(Recovery recovery, TxnId txnId, List<Fact> superseding)
    {
        List<Shard> shards = shards(recovery);
        for (Fact fact : superseding)
        {
            boolean single = false, none = true;
            for (Shard shard : shards)
            {
                int both = 0;
                for (Id id : shard.nodes)
                    if (preAccepted.containsKey(new Key(fact.txnId, id)) && txnId.equals(preAccepted.get(new Key(txnId, id)))) ++both;
                single |= both == 1;
                none &= both == 0;
            }
            if (single) observeCase("case:C-qi-6", txnId + " superseded by " + fact.txnId);
            else if (none && !shards.isEmpty()) observeCase("case:C-qi-6z", txnId + " superseded by " + fact.txnId);
        }
    }

    /** whether to report each case reached as a run feature (see {@link ScenarioOptions#caseFeatures}) */
    boolean caseFeatures;
    /** whether the rules motivated by specific known faults are off (see {@link Provenance}, {@link ScenarioOptions#hardOracles}) */
    boolean hard;
    /** whether NP6 (NP5 for privileged NoMediumPath transactions) is checked (see {@link ScenarioOptions#depsPlusNoMediumPath}) */
    ScenarioOptions.DepsPlusScope depsPlusNoMediumPath = ScenarioOptions.DepsPlusScope.OFF;
    /** decisions to check once local work has drained */
    final List<Runnable> pendingDecisions = new ArrayList<>();
    /** the normal path's rules */
    final PathConformance path = new PathConformance(this);
    /** report-only counters of the StableThenRead empty-slice read's precondition (Request 29) */
    final ReadSliceObserver reads = new ReadSliceObserver(this);

    /** (measurement) a note on a transaction, e.g. its original coordinator's crash (see ScheduleDirector#coordinatorCrashNote); null for none */
    public @Nullable java.util.function.Function<TxnId, String> txnNote;

    public RecoveryConformance(ProtocolModel model, DirectedNetwork network, Map<Id, Node> nodes, LongFunction<Topology> topologies, IntSupplier epochs, OracleStats stats)
    {
        this.model = model;
        this.network = network;
        this.nodes = nodes;
        this.topologies = topologies;
        this.epochs = epochs;
        this.stats = stats;
    }

    /*
     * Observation
     */

    /** diagnosis: print every message whose text contains this (e.g. a TxnId), as the oracle sees it */
    static final String TRACE = System.getProperty("accord.directed.conformanceTrace", "");

    private static void trace(String event, Object message)
    {
        if (!TRACE.isEmpty())
        {
            String text = String.valueOf(message);
            if (text.contains(TRACE)) System.out.println("CONFORMANCE-TRACE " + event + " " + text);
        }
    }

    @Override
    public void onSend(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient())
            return;
        if (!TRACE.isEmpty()) trace("send " + message.src() + "->" + message.dst(), message.message() + (message.isReply() ? " (reply to " + model.stateOf(message) + ")" : ""));
        if (message.isReply())
        {
            ProtocolModel.PhaseState state = model.stateOf(message);
            onReplySent(message.src(), state, message.message());
            reads.onReplySent(message.src(), message.dst(), message.requestId(), message.message());
            if (state != null)
                path.onReplySent(message.src(), state.txnId, state.phase, state.ballot, message.message());
            if (message.message() instanceof RecoverAwaitOk)
            {
                RecoverAwait request = awaits.remove(java.util.List.of(message.dst(), message.requestId()));
                if (request != null)
                    onAwaitReply(message.src(), request, (RecoverAwaitOk) message.message());
            }
        }
        else
        {
            onRequestSent(message.src(), (Request) message.message());
            path.onRequestSent(message.src(), (Request) message.message());
            reads.onRequestSent(message.src(), message.dst(), message.requestId(), (Request) message.message());
            if (message.message() instanceof RecoverAwait)
                awaits.put(java.util.List.of(message.src(), message.requestId()), (RecoverAwait) message.message());
        }
    }

    @Override
    public void onDeliver(DirectedNetwork.InFlight message)
    {
        if (message.isFromClient())
            return;
        if (!TRACE.isEmpty()) trace("deliver " + message.src() + "->" + message.dst() + (message.isReply() ? " awaiting=" + network.isAwaiting(message.dst(), message.requestId()) : ""), message.message() + (message.isReply() ? " (reply to " + model.stateOf(message) + ")" : ""));
        if (!message.isReply())
        {
            path.onRequestDelivered(message.dst(), (Request) message.message());
            if (message.message() instanceof BeginRecovery)
                onRecoverDelivered(message.dst(), (BeginRecovery) message.message());
            return;
        }
        ProtocolModel.PhaseState replied = model.stateOf(message);
        if (replied != null && message.message() instanceof Reply && network.isAwaiting(message.dst(), message.requestId()))
            path.onReplyReceived(message.src(), replied.txnId, replied.phase, replied.ballot, (Reply) message.message());
        if (message.message() instanceof RecoverReply)
        {
            ProtocolModel.PhaseState state = model.stateOf(message);
            // a reply the coordinator no longer awaits (its request timed out or failed) does not reach it
            if (state != null && state.phase == ProtocolModel.Phase.BEGIN_RECOVERY && network.isAwaiting(message.dst(), message.requestId()))
                onRecoverReceived(state.txnId, state.ballot, message.src(), (RecoverReply) message.message());
        }
    }

    @Override
    public void onLocalRequest(Node node, Request request)
    {
        if (!TRACE.isEmpty()) trace("local " + node.id(), request);
        reads.learn(request);
        path.onRequestSent(node.id(), request);
        path.onRequestDelivered(node.id(), request);
        if (request instanceof BeginRecovery)
        {
            onRequestSent(node.id(), request);
            onRecoverDelivered(node.id(), (BeginRecovery) request);
        }
        else
        {
            onRequestSent(node.id(), request);
        }
    }

    @Override
    public void onLocalReply(Node node, Request request, Reply reply, boolean delivered)
    {
        if (!TRACE.isEmpty()) trace("local-reply " + node.id() + " delivered=" + delivered, reply + " to " + request);
        reads.onLocal(node.id(), request, reply);
        if (request instanceof PreAccept || request instanceof Accept)
        {
            TxnId txnId = request instanceof PreAccept ? ((PreAccept) request).txnId : ((Accept) request).txnId;
            ProtocolModel.Phase phase = request instanceof PreAccept ? ProtocolModel.Phase.PRE_ACCEPT : ProtocolModel.Phase.ACCEPT;
            Ballot ballot = request instanceof PreAccept ? Ballot.ZERO : ((Accept) request).ballot;
            path.onReplySent(node.id(), txnId, phase, ballot, reply);
            if (delivered)
                path.onReplyReceived(node.id(), txnId, phase, ballot, reply);
        }
        if (request instanceof PreAccept && reply instanceof PreAccept.PreAcceptOk)
        {
            TxnId txnId = ((PreAccept) request).txnId;
            Timestamp witnessedAt = ((PreAccept.PreAcceptOk) reply).witnessedAt;
            preAccepted.put(new Key(txnId, node.id()), witnessedAt);
            if (txnId.equals(witnessedAt)) onFastVote(txnId);
        }
        else if (request instanceof BeginRecovery && reply instanceof RecoverReply)
        {
            BeginRecovery begin = (BeginRecovery) request;
            checkReply(node.id(), begin.txnId, begin.ballot, (RecoverReply) reply);
            if (delivered)
                onRecoverReceived(begin.txnId, begin.ballot, node.id(), (RecoverReply) reply);
        }
        else if (request instanceof RecoverAwait && reply instanceof RecoverAwaitOk)
        {
            onAwaitReply(node.id(), (RecoverAwait) request, (RecoverAwaitOk) reply);
        }
    }

    /** RecoverAwait requests in flight, by (coordinator, request id), so that their replies can be checked */
    final Map<List<Object>, RecoverAwait> awaits = new HashMap<>();
    /** RecoverAwait Accept replies sent, checked once local work has drained (the reply may be sent from inside the task that updates the store) */
    final List<Object[]> awaitAccepts = new ArrayList<>();

    private void onAwaitReply(Id from, RecoverAwait request, RecoverAwaitOk reply)
    {
        if (reply != RecoverAwaitOk.Accept)
            return;
        // only the waits whose answers decide the recovery (l.116-131): the simple wait (HasStableDeps; HasCommittedDeps
        // is documented for recovery's remote listeners too) and the coordinator-rejects wait; not e.g. the partial
        // recovery's wait for a decided executeAt (awaitPartialSimple, HasDecidedExecuteAt), whose answer is unused
        Await.Until until = request.until;
        boolean decides = until == Await.Until.HasStableDeps || until == Await.Until.HasCommittedDeps || until == Await.Until.CommittedOrNotFastPathCommit;
        if (!decides || !isPlain(request.txnId) || !isPlain(request.recoverId) || epochs.getAsInt() > 1)
        {
            skip(Rule.RA1_AWAIT_SUPERSEDED, Rule.RA2_AWAIT_STABLE);
            return;
        }
        awaitAccepts.add(new Object[] { from, request });
    }

    private void checkAwaitAccepts()
    {
        if (awaitAccepts.isEmpty())
            return;
        List<Object[]> pending = new ArrayList<>(awaitAccepts);
        awaitAccepts.clear();
        for (Object[] p : pending)
            checkAwaitAccept((Id) p[0], (RecoverAwait) p[1]);
    }

    /**
     * RA1/RA2 (l.116-131, as the implementation's replica answers for its coordinator): an Accept says the awaited
     * earlier transaction is committed without superseding the recovered one. At each store of the replica that owns it
     * in the request's scope, its record must then be invalidated or truncated, decided with ts' < t0 (ts is final once
     * committed: Invariant inv:slow-path-ms-t), or decided with the recovered transaction in its deps; for the last,
     * the deps must be final (stable), since a commit counts only at cbal >= b' (l.111, l.120, l.126) and the request
     * does not carry b'. The deps test is RD3's (any dep).
     */
    private void checkAwaitAccept(Id from, RecoverAwait request)
    {
        TxnId wait = request.txnId, txnId = request.recoverId;
        Node node = nodes.get(from);
        if (node == null)
            return;
        boolean any = false;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Command c = LocalCommands.get(store, wait);
            if (c == null || c.participants() == null || request.scope.intersecting(c.participants().owns(), Minimal).isEmpty())
                continue;
            any = true;
            Phase phase = Phase.of(c.status());
            switch (phase)
            {
                case INVALIDATED: case TRUNCATED:
                    continue;
                case PRECOMMIT: case COMMIT: case STABLE:
                    if (c.executeAt() != null && c.executeAt().compareTo(txnId) < 0)
                        continue;
                    if (phase == Phase.PRECOMMIT)
                        break;
                    boolean depends = c.partialDeps() != null && c.partialDeps().contains(txnId);
                    if (!depends)
                    {
                        check(Rule.RA1_AWAIT_SUPERSEDED);
                        fail(Rule.RA1_AWAIT_SUPERSEDED, from + " accepted RecoverAwait(" + wait + ") for the recovery of " + txnId + " though its record " + c.saveStatus() + " at " + c.executeAt() + " does not depend on it: " + LocalCommands.describe(nodes.values(), wait));
                        return;
                    }
                    if (phase == Phase.STABLE)
                        continue;
                    // RA2 is for W proper (l.39-41: earlier transactions, awaited by the implementation's simple wait).
                    // The coordinator-rejects wait (awaitSupersedingCoord, CommittedOrNotFastPathCommit) is for WP's
                    // members, which join W_all at ballot 0 (l.109), so that any commit qualifies (bench/BC-ctl24, -keys 2)
                    if (request.until == Await.Until.CommittedOrNotFastPathCommit || wait.compareTo(txnId) > 0)
                    {
                        skip(Rule.RA2_AWAIT_STABLE);
                        continue;
                    }
                    check(Rule.RA2_AWAIT_STABLE);
                    // diagnosis: the paper's own form (l.111, l.120): is the commit below a ballot at which the awaited transaction was accepted?
                    Ballot committed = c.acceptedOrCommitted(), highest = highestBallot(wait);
                    boolean below = committed != null && highest != null && committed.compareTo(highest) < 0;
                    observe(below ? "ra2-commit-below-a-higher-accept" : "ra2-commit-at-the-highest-ballot", wait + " for " + txnId);
                    fail(Rule.RA2_AWAIT_STABLE, from + " accepted RecoverAwait(" + wait + ") for the recovery of " + txnId + " (" + request.until + ") on deps committed at " + committed + " but not stable (" + c.saveStatus() + ", executeAt " + c.executeAt()
                                                + "); the highest ballot it is accepted or committed at anywhere is " + highest + (below ? " (the paper's l.120 would not count this commit)" : "") + ": " + LocalCommands.describe(nodes.values(), wait));
                    return;
                default:
            }
            // undecided (or PreCommitted with ts' > t0) at a store that answered: not a rule (yet), observed
            observe("ra-accept-undecided", from + " " + wait + " " + c.saveStatus() + " for " + txnId);
            return;
        }
        if (!any) skip(Rule.RA1_AWAIT_SUPERSEDED, Rule.RA2_AWAIT_STABLE);
        else check(Rule.RA1_AWAIT_SUPERSEDED);
    }

    private @Nullable Ballot highestBallot(TxnId txnId)
    {
        Ballot[] highest = { null };
        LocalCommands.forEach(nodes.values(), txnId, (n, s, id, c) -> {
            Ballot b = c.acceptedOrCommitted();
            if (b != null && (highest[0] == null || b.compareTo(highest[0]) > 0))
                highest[0] = b;
        });
        return highest[0];
    }

    private void onReplySent(Id from, @Nullable ProtocolModel.PhaseState state, Message reply)
    {
        if (state == null)
            return;
        if (state.phase == ProtocolModel.Phase.PRE_ACCEPT && reply instanceof PreAccept.PreAcceptOk)
        {
            Timestamp witnessedAt = ((PreAccept.PreAcceptOk) reply).witnessedAt;
            preAccepted.put(new Key(state.txnId, from), witnessedAt);
            if (state.txnId.equals(witnessedAt)) onFastVote(state.txnId);
        }
        else if (state.phase == ProtocolModel.Phase.BEGIN_RECOVERY && reply instanceof RecoverReply)
            checkReply(from, state.txnId, state.ballot, (RecoverReply) reply);
    }

    private Recovery recovery(TxnId txnId, Ballot ballot)
    {
        return recoveries.computeIfAbsent(new Key(txnId, ballot), ignore -> new Recovery(txnId, ballot));
    }

    private void onRequestSent(Id from, Request request)
    {
        if (request instanceof BeginRecovery)
        {
            BeginRecovery begin = (BeginRecovery) request;
            Recovery recovery = recovery(begin.txnId, begin.ballot);
            if (recovery.request == null)
            {
                recovery.request = begin;
                // a retry: the same coordinator's earlier attempt had a quorum but decided nothing (e.g. an inconclusive wait)
                for (Recovery earlier : recoveries.values())
                {
                    if (earlier != recovery && earlier.txnId.equals(begin.txnId) && earlier.coordinator().equals(from) && earlier.quorumReached && !earlier.decided && !earlier.preempted && earlier.ballot.compareTo(begin.ballot) < 0)
                    {
                        observeCase("case:C-rec-8c", begin.txnId.toString());
                        earlier.preempted = true;
                    }
                }
            }
        }
        else if (request instanceof Accept)
        {
            Accept accept = (Accept) request;
            onDecision(accept.txnId, accept.ballot, accept.executeAt);
        }
        else if (request instanceof Accept.NotAccept)
        {
            Accept.NotAccept notAccept = (Accept.NotAccept) request;
            onDecision(notAccept.txnId, notAccept.ballot, null);
        }
        else if (request instanceof Commit)
        {
            Commit commit = (Commit) request;
            onDecision(commit.txnId, commit.ballot, commit.executeAt);
        }
        else if (request instanceof Apply)
        {
            Apply apply = (Apply) request;
            onDecision(apply.txnId, apply.ballot, apply.executeAt);
        }
        else if (request instanceof Commit.Invalidate)
        {
            // carries no ballot: attribute it to the sender's latest recovery of the transaction that has a quorum and
            // has not yet decided (invalidating once it found the transaction invalidated)
            TxnId txnId = request.primaryTxnId();
            Recovery latest = null;
            for (Recovery recovery : recoveries.values())
            {
                if (recovery.txnId.equals(txnId) && recovery.coordinator().equals(from) && (latest == null || recovery.ballot.compareTo(latest.ballot) > 0))
                    latest = recovery;
            }
            if (latest != null && latest.quorumReached && !latest.decided)
            {
                // not its own decision if another ballot's invalidation had been chosen (its NotAccept OKs, counting
                // its coordinator's local one, form a slow quorum in every shard of its scope) or an invalidation was
                // begun: the sender may have learned the outcome (e.g. a later recovery by another node invalidated it)
                ProtocolModel.TxnState txn = model.get(txnId);
                Ballot own = latest.ballot;
                Ballot chosen = txn == null ? null : txn.ballots().stream().filter(b -> !b.equals(own)
                        && (invalidationChosen(txnId, txn.get(b, ProtocolModel.Phase.NOT_ACCEPT)) || txn.get(b, ProtocolModel.Phase.BEGIN_INVALIDATION) != null)).findFirst().orElse(null);
                if (chosen != null)
                    observeCase("commit-invalidate-learned", from + " sent CommitInvalidate for " + txnId + " after the invalidation at " + chosen + " (its own recovery at " + own + " had not decided)");
                else
                    onDecision(latest, null);
            }
        }
    }

    /**
     * NP3: whether the recovery of txnId at ballot received a reply (while awaiting it) reporting txnId decided to
     * execute (PreCommitted or later, not invalidated): the value is then known chosen (R l.61-67), as when a decided
     * replica learned it by fetching rather than from a Commit message
     */
    boolean recoveryLearnedDecision(TxnId txnId, Ballot ballot)
    {
        Recovery recovery = recoveries.get(new Key(txnId, ballot));
        if (recovery == null)
            return false;
        for (RecoverReply reply : recovery.quorum.values())
        {
            if (!(reply instanceof RecoverOk)) continue;
            Status status = ((RecoverOk) reply).status;
            if (status.compareTo(Status.PreCommitted) >= 0 && status != Status.Invalidated && status != Status.Truncated)
            {
                observeCase("np3-recovery-learned-decision", txnId + " at " + ballot + ": a reply reports " + status);
                return true;
            }
        }
        return false;
    }

    /** whether a NotAccept round's OKs (sent, plus its coordinator's) form a slow quorum in every shard of its scope */
    private boolean invalidationChosen(TxnId txnId, @Nullable ProtocolModel.PhaseState notAccept)
    {
        if (notAccept == null || notAccept.sentOk.isEmpty())
            return false;
        java.util.Set<Id> oks = new java.util.TreeSet<>(notAccept.sentOk);
        oks.add(notAccept.coordinator());
        boolean any = false;
        for (Shard shard : topologies.apply(txnId.epoch()).shards())
        {
            if (notAccept.scope != null && !notAccept.scope.intersects(shard.range))
                continue;
            if (notAccept.scope == null && shard.nodes.stream().noneMatch(oks::contains))
                continue;
            any = true;
            int count = 0;
            for (Id id : shard.nodes) if (oks.contains(id)) ++count;
            if (count < shard.slowQuorumSize)
                return false;
        }
        return any;
    }

    private void onRecoverDelivered(Id to, BeginRecovery request)
    {
        Recovery recovery = recovery(request.txnId, request.ballot);
        if (recovery.request == null)
            recovery.request = request;
        Node node = nodes.get(to);
        recovery.pre.put(to, facts(node, request.txnId));
        Ballot promised = Ballot.ZERO;
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Command command = LocalCommands.get(store, request.txnId);
            if (command != null && command.promised().compareTo(promised) > 0)
                promised = command.promised();
        }
        recovery.prePromised.put(to, promised);
    }

    private void onRecoverReceived(TxnId txnId, Ballot ballot, Id from, RecoverReply reply)
    {
        Recovery recovery = recovery(txnId, ballot);
        if (recovery.quorumReached || recovery.preempted || recovery.decided)
            return;
        switch (reply.kind())
        {
            case Reject: case Truncated:
                recovery.preempted = true;
                return;
        }
        recovery.quorum.put(from, reply);
        List<Shard> shards = shards(recovery);
        if (shards.isEmpty())
            return;
        for (Shard shard : shards)
        {
            int count = 0;
            for (Id id : recovery.quorum.keySet())
                if (shard.contains(id)) ++count;
            if (count < shard.recoveryQuorumSize)
                return;
        }
        recovery.quorumReached = true;
    }

    private List<Shard> shards(Recovery recovery)
    {
        List<Shard> shards = new ArrayList<>();
        FullRoute<?> route = recovery.request == null ? null : recovery.request.route;
        if (route == null)
            return shards;
        for (Shard shard : topologies.apply(recovery.txnId.epoch()).shards())
        {
            if (route.intersects(shard.range))
                shards.add(shard);
        }
        return shards;
    }

    /*
     * Rules: replies
     */

    boolean inScope(TxnId txnId)
    {
        return isPlain(txnId) && epochs.getAsInt() == 1;
    }

    private void checkReply(Id from, TxnId txnId, Ballot ballot, RecoverReply reply)
    {
        if (!(reply instanceof RecoverOk))
            return;
        RecoverOk ok = (RecoverOk) reply;
        Recovery recovery = recovery(txnId, ballot);
        if (!inScope(txnId) || recovery.request == null)
        {
            skip(Rule.RR1_PROMISE, Rule.RR3_SUPERSEDING, Rule.RR4_WAIT, Rule.RR5_VOTE, Rule.RR6_COORD_REJECTS, Rule.RR8_OPTIMISED_WAIT);
            return;
        }

        // RR1: the replica had not promised a higher ballot (l.21)
        Ballot prePromised = recovery.prePromised.get(from);
        if (prePromised == null || prePromised.equals(ballot)) skip(Rule.RR1_PROMISE);
        else
        {
            check(Rule.RR1_PROMISE);
            if (prePromised.compareTo(ballot) > 0)
                fail(Rule.RR1_PROMISE, from + " replied " + ok.status + " to BeginRecovery of " + txnId + " at " + ballot + " having promised " + prePromised);
        }

        // RR5: a pre-accepted replica reports the timestamp it voted (unprivileged coordinators only)
        Timestamp voted = preAccepted.get(new Key(txnId, from));
        if (ok.status != Status.PreAccepted || voted == null || txnId.hasPrivilegedCoordinator()) skip(Rule.RR5_VOTE);
        else
        {
            check(Rule.RR5_VOTE);
            if (!voted.equals(ok.executeAt) || ok.selfAcceptsFastPath != voted.equals(txnId))
                fail(Rule.RR5_VOTE, from + " voted " + voted + " for " + txnId + " in PreAcceptOK, but reports executeAt " + ok.executeAt + " (accepts fast path " + ok.selfAcceptsFastPath + ") to BeginRecovery at " + ballot);
        }

        // RR3, RR4: superseding and potentially superseding transactions (only meaningful when the recovered
        // transaction is pre-accepted at the replica, and the recovery examines the fast path)
        Map<Integer, Map<TxnId, Fact>> pre = recovery.pre.get(from);
        int flags = recovery.request.flags;
        boolean recoverFastPath = BeginRecovery.RecoveryFlags.forceRecoverFastPath(flags) || (txnId.hasFastPath() && !BeginRecovery.RecoveryFlags.isFastPathDecided(flags));
        if (ok.status != Status.PreAccepted || pre == null || !recoverFastPath)
        {
            if (ok.status == Status.PreAccepted && recoverFastPath && ok.supersedingRejects)
                onReject(from, txnId, recovery.request.route, null, from + " rejected the fast path of " + txnId + " (no facts at delivery) in its reply to BeginRecovery at " + ballot);
            skip(Rule.RR3_SUPERSEDING, Rule.RR4_WAIT, Rule.RR6_COORD_REJECTS, Rule.RR8_OPTIMISED_WAIT);
            return;
        }

        unwitnessedLaterVote = null;
        List<Fact> superseding = new ArrayList<>(), waiting = new ArrayList<>(), optimisedWaiting = new ArrayList<>(), coordRejects = new ArrayList<>(), supersedingPerKey = new ArrayList<>();
        boolean earlierAcceptedLacking = false, unreportedEarlierPreAccepted = false, unstableDepOnly = false, supersedingAtRouteKey = false;
        boolean init = true;
        for (Map<TxnId, Fact> m : pre.values()) init &= !m.containsKey(txnId);
        if (init) observeCase("case:C-rr-1", txnId.toString());
        boolean liberal = false, inconclusive = false;
        Node node = nodes.get(from);
        Map<Integer, Map<TxnId, Fact>> post = facts(node, txnId);
        // the keys of the transaction each store owns (from the request: a store that did not know the transaction
        // creates its command in the same task that replies, before its state is written back)
        Participants<?> keys = recovery.request.partialTxn == null ? null : recovery.request.partialTxn.keys().toParticipants();
        if (keys == null)
        {
            if (ok.supersedingRejects)
                onReject(from, txnId, recovery.request.route, null, from + " rejected the fast path of " + txnId + " (keys unknown) in its reply to BeginRecovery at " + ballot);
            skip(Rule.RR3_SUPERSEDING, Rule.RR4_WAIT, Rule.RR6_COORD_REJECTS, Rule.RR8_OPTIMISED_WAIT);
            return;
        }
        for (DelayedCommandStore store : LocalCommands.stores(node))
        {
            Participants<?> owns = keys.slice(store.unsafeGetRangesForEpoch().allAt(txnId.epoch()), Minimal);
            Map<TxnId, Fact> before = pre.getOrDefault(store.id(), Map.of());
            // for classifying rejects only: the route's keys here (e.g. a home key the transaction does not access)
            Participants<?> routeOwns = recovery.request.route == null ? owns : recovery.request.route.slice(store.unsafeGetRangesForEpoch().allAt(txnId.epoch()), Minimal);
            for (Fact fact : post.get(store.id()).values())
            {
                if (fact.txnId.equals(txnId) || fact.owns == null || !fact.owns.intersects(routeOwns) || !fact.txnId.witnesses(txnId) || !isPlain(fact.txnId))
                    continue;
                if (isSupersedingPerKey(fact, txnId, routeOwns.intersecting(fact.owns, Minimal))) supersedingAtRouteKey = true;
            }
            if (owns.isEmpty())
                continue;
            for (Fact fact : post.get(store.id()).values())
            {
                if (fact.txnId.equals(txnId) || fact.owns == null || !fact.owns.intersects(owns) || !fact.txnId.witnesses(txnId))
                    continue;
                if (!isPlain(fact.txnId) || fact.phase == Phase.TRUNCATED || fact.phase == Phase.PRECOMMIT)
                {
                    inconclusive = true;
                    continue;
                }
                boolean stable = fact.same(before.get(fact.txnId));
                Participants<?> shared = owns.intersecting(fact.owns, Minimal);
                if (stable && isSupersedingPerKey(fact, txnId, shared)) supersedingPerKey.add(fact);
                if (fact.phase == Phase.ACCEPT && fact.txnId.compareTo(txnId) < 0 && fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0 && lacksAtSomeKey(fact, shared))
                    earlierAcceptedLacking = true;
                if ((fact.phase == Phase.ACCEPT || fact.phase.isDecided()) && Boolean.TRUE.equals(fact.depends) && !fact.stableDep
                    && (fact.txnId.compareTo(txnId) > 0 || (fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0)))
                    unstableDepOnly = true;
                if (fact.phase == Phase.PREACCEPT && fact.txnId.compareTo(txnId) < 0 && fact.defined && !ok.simpleWait.contains(fact.txnId) && !ok.simpleNoWait.contains(fact.txnId))
                    unreportedEarlierPreAccepted = true;
                // the optimised W (l.41), where the implementation means to follow it: either transaction privileged
                // (not ACCEPT_NOOP: a NotAccept names only some keys, and the implementation registers the transaction only
                // there, while a Fact is per store: a false positive in bench/BC-fp5-*, see B-rules.md)
                if (stable && fact.defined && fact.txnId.compareTo(txnId) < 0 && fact.phase == Phase.PREACCEPT
                    && (txnId.hasPrivilegedCoordinator() || fact.txnId.hasPrivilegedCoordinator()))
                    optimisedWaiting.add(fact);
                if (isSuperseding(fact, txnId)) { if (stable) superseding.add(fact); }
                else if (isPotentiallySuperseding(fact, txnId)) { if (stable) waiting.add(fact); }
                else if (isUnwitnessedByCoordinator(fact, txnId, from)) { if (stable) coordRejects.add(fact); }
                liberal |= mayBeSuperseding(fact, txnId);
            }
        }

        if (inconclusive)
        {
            if (ok.supersedingRejects)
                onReject(from, txnId, recovery.request.route, post, from + " rejected the fast path of " + txnId + " (inconclusive facts) in its reply to BeginRecovery at " + ballot + " holding " + describe(post, txnId));
            skip(Rule.RR3_SUPERSEDING, Rule.RR4_WAIT, Rule.RR6_COORD_REJECTS, Rule.RR8_OPTIMISED_WAIT);
            return;
        }

        check(Rule.RR3_SUPERSEDING);
        // per key (the implementation's reading, which also contains the any-key reading's S)
        if (!supersedingPerKey.isEmpty() && !ok.supersedingRejects)
            fail(Rule.RR3_SUPERSEDING, from + " holds " + supersedingPerKey + " superseding " + txnId + " (per key), but its reply to BeginRecovery at " + ballot + " does not reject: " + ok);
        if (ok.supersedingRejects)
        {
            // why it rejects: Definition 1 per key; or the implementation's reject for an earlier transaction accepted
            // to execute after t0 without depending on it (where l.39-41 waits instead); or neither
            String cause;
            if (!supersedingPerKey.isEmpty())
            {
                cause = "superseding-per-key " + supersedingPerKey.stream().map(Fact::detail).collect(java.util.stream.Collectors.toList());
                observeCase("case:C-rr-3", txnId.toString());
                supersedingIntersection(recovery, txnId, supersedingPerKey);
                for (Fact fact : supersedingPerKey)
                    observeCase(fact.phase == Phase.ACCEPT ? "case:C-rr-3c" : fact.txnId.compareTo(txnId) < 0 ? "case:C-rr-3a" : "case:C-rr-3b", txnId.toString());
            }
            else if (supersedingAtRouteKey) cause = "reject-route-key";
            else if (unstableDepOnly) cause = "reject-unstable-dep";
            else if (earlierAcceptedLacking) cause = "reject-earlier-accepted";
            else if (!liberal) cause = "reject-without-superseding";
            else cause = "reject-other";
            String reject = from + " rejected the fast path of " + txnId + " (" + cause + ") in its reply to BeginRecovery at " + ballot + " (keys " + keys + ", route " + recovery.request.route + ") holding " + describe(post, txnId);
            if (supersedingPerKey.isEmpty())
                observe(cause, reject);
            // the implementation elides from new deps a committed transaction that a later stable write it reports
            // depends on (CommandsForKey, "transitive dependency elision"), so a later transaction may witness us only
            // transitively; its reject then rests on the implementation's own argument, not on Prop. prop:cond-S
            onReject(from, txnId, recovery.request.route, post, reject);
        }
        for (Fact fact : waiting)
        {
            // C-rr-4a's example names the earlier transaction and its deps (how it came to depend on us: C-coverage.md)
            observeCase(Boolean.TRUE.equals(fact.depends) ? "case:C-rr-4a" : "case:C-rr-4b", Boolean.TRUE.equals(fact.depends) ? txnId + " (keys " + keys + ") at " + from + ": " + fact.detail() : txnId.toString());
            // (measurement: the earlier, potentially superseding X's and the recovered Y's original coordinators' crashes)
            if (txnNote != null)
            {
                String c = Boolean.TRUE.equals(fact.depends) ? "4a" : "4b";
                observe("diag:C-rr-" + c + " X " + txnNote.apply(fact.txnId), txnId.toString());
                observe("diag:C-rr-" + c + " Y " + txnNote.apply(txnId), txnId.toString());
                observe("diag:C-rr-" + c + " X/Y " + txnNote.apply(fact.txnId) + " / " + txnNote.apply(txnId), txnId.toString());
            }
        }
        if (unreportedEarlierPreAccepted && !ok.supersedingRejects)
            observeCase("case:C-rr-7", txnId.toString());

        check(Rule.RR4_WAIT);
        if (!ok.supersedingRejects)
        {
            for (Fact fact : waiting)
            {
                if (!ok.simpleWait.contains(fact.txnId) && !ok.simpleNoWait.contains(fact.txnId))
                    fail(Rule.RR4_WAIT, from + " holds " + fact + " potentially superseding " + txnId + ", but its reply to BeginRecovery at " + ballot + " neither waits for it nor rejects: " + ok);
            }
        }

        if (optimisedWaiting.isEmpty()) skip(Rule.RR8_OPTIMISED_WAIT);
        else
        {
            check(Rule.RR8_OPTIMISED_WAIT);
            if (!ok.supersedingRejects)
            {
                for (Fact fact : optimisedWaiting)
                {
                    if (!ok.simpleWait.contains(fact.txnId) && !ok.simpleNoWait.contains(fact.txnId))
                        fail(Rule.RR8_OPTIMISED_WAIT, from + " holds " + fact + " earlier than " + txnId + " (a privileged coordinator is involved), but its reply to BeginRecovery at " + ballot + " neither waits for it nor rejects: " + ok);
                }
            }
        }

        check(Rule.RR6_COORD_REJECTS);
        if (unwitnessedLaterVote != null && !ok.supersedingRejects && !ok.supersedingCoordRejects.contains(unwitnessedLaterVote.txnId))
        {
            observe("wp-not-reported-after-later-vote", from + " pre-accepted " + unwitnessedLaterVote + " (voting later than its t0) whose coordinator's deps lack " + txnId + "; not reported to BeginRecovery at " + ballot);
            recovery(txnId, ballot).unreportedWp.computeIfAbsent(unwitnessedLaterVote.txnId, ignore -> new java.util.TreeSet<>()).add(from);
        }
        unwitnessedLaterVote = null;
        if (!ok.supersedingRejects)
        {
            for (Fact fact : coordRejects)
            {
                if (!ok.supersedingCoordRejects.contains(fact.txnId))
                    fail(Rule.RR6_COORD_REJECTS, from + " pre-accepted " + fact + " whose coordinator's deps lack " + txnId + ", but its reply to BeginRecovery at " + ballot + " does not report it (WP) nor reject: " + ok);
            }
        }
    }

    /**
     * WP (l.44): a later transaction with a privileged coordinator (with deps), pre-accepted here from its
     * coordinator's PreAccept (this replica voted on it, and is not its coordinator), whose coordinator's deps D0
     * (l.42) lack txnId
     */
    private @Nullable Fact unwitnessedLaterVote;

    private boolean isUnwitnessedByCoordinator(Fact fact, TxnId txnId, Id at)
    {
        if (fact.phase != Phase.PREACCEPT || fact.txnId.compareTo(txnId) <= 0 || !fact.txnId.is(TxnId.FastPath.PrivilegedCoordinatorWithDeps) || at.equals(fact.txnId.node))
            return false;
        Deps coordinatorDeps = path.coordinatorDepsAt.get(new Key(fact.txnId, at));
        if (coordinatorDeps == null || coordinatorDeps.contains(txnId))
            return false;
        List<PathConformance.Vote> votes = path.votes.get(at);
        if (votes == null)
            return false;
        // only if this replica voted t0 for it: a replica that voted later does not report it (observed; see B-rules.md
        // Open questions), though l.44 does not depend on the vote
        for (PathConformance.Vote vote : votes)
        {
            if (!vote.txnId.equals(fact.txnId)) continue;
            if (vote.witnessedAt.equals(fact.txnId)) return true;
            unwitnessedLaterVote = fact;
        }
        return false;
    }

    /**
     * Per key (the implementation's reading of l.34's {@code id not in dep[id']}, which visits each key): true if, at some key
     * both transactions own here and its deps cover, the deps of {@code fact} lack txnId
     */
    static boolean lacksAtSomeKey(Fact fact, Participants<?> shared)
    {
        if (fact.depKeys == null || fact.depCovering == null)
            return false;
        Participants<?> covered = shared.intersecting(fact.depCovering, Minimal);
        return !covered.isEmpty() && !covered.without(fact.depKeys).isEmpty();
    }

    /** Definition 1 (l.34-35) per key: committed or stable with ts > t0, or accepted with t0' > t0; not depending on txnId at a shared key */
    static boolean isSupersedingPerKey(Fact fact, TxnId txnId, Participants<?> shared)
    {
        if (!fact.defined || !lacksAtSomeKey(fact, shared))
            return false;
        switch (fact.phase)
        {
            case COMMIT: case STABLE: return fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0;
            case ACCEPT: return fact.txnId.compareTo(txnId) > 0;
            default: return false;
        }
    }

    /** Definition 1 (l.34-35): committed or stable with ts > t0, or accepted with t0' > t0; either not depending on txnId */
    static boolean isSuperseding(Fact fact, TxnId txnId)
    {
        if (!fact.defined || !Boolean.FALSE.equals(fact.depends))
            return false;
        switch (fact.phase)
        {
            case COMMIT: case STABLE: return fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0;
            case ACCEPT: return fact.txnId.compareTo(txnId) > 0;
            default: return false;
        }
    }

    /** Definition 2 (l.39-41, the unoptimised W, which the optimised W contains): accepted with t0' < t0 < ts' */
    static boolean isPotentiallySuperseding(Fact fact, TxnId txnId)
    {
        return fact.defined && fact.phase == Phase.ACCEPT && fact.txnId.compareTo(txnId) < 0 && fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0;
    }

    /** a liberal reading of what might lead a replica to reject: anything decided or accepted to execute after t0 without (known) dependency on it */
    static boolean mayBeSuperseding(Fact fact, TxnId txnId)
    {
        if (Boolean.TRUE.equals(fact.depends))
            return false;
        switch (fact.phase)
        {
            case ACCEPT: case PRECOMMIT: case COMMIT: case STABLE:
                return fact.txnId.compareTo(txnId) > 0 || (fact.executeAt != null && fact.executeAt.compareTo(txnId) > 0);
            case TRUNCATED: return true;
            default: return false;
        }
    }

    private static String describe(Map<Integer, Map<TxnId, Fact>> facts, TxnId txnId)
    {
        StringBuilder sb = new StringBuilder();
        facts.forEach((store, map) -> map.values().forEach(f -> { if (!f.txnId.equals(txnId)) sb.append(store).append(':').append(f).append(' '); }));
        return sb.toString();
    }

    /*
     * Rules: decisions
     */

    private void onDecision(TxnId txnId, Ballot ballot, @Nullable Timestamp executeAt)
    {
        if (ballot.equals(Ballot.ZERO))
            return;
        Recovery recovery = recoveries.get(new Key(txnId, ballot));
        if (recovery != null && !recovery.decided)
            onDecision(recovery, executeAt);
    }

    /**
     * @param executeAt the executeAt decided, or null for invalidation
     */
    private void onDecision(Recovery recovery, @Nullable Timestamp executeAt)
    {
        // checked once local work has drained: a decision may be sent from within the local task that commits what
        // it awaited (e.g. a local invalidation notifying a RecoverAwait), before the store's state is updated
        recovery.decided = true;
        pendingDecisions.add(() -> checkDecision(recovery, executeAt));
    }

    private void checkDecisions()
    {
        while (!pendingDecisions.isEmpty())
            pendingDecisions.remove(0).run();
    }

    private void checkDecision(Recovery recovery, @Nullable Timestamp executeAt)
    {
        TxnId txnId = recovery.txnId;
        String decision = executeAt == null ? "invalidate" : "execute at " + executeAt;
        if (!inScope(txnId) || recovery.request == null || recovery.preempted)
        {
            skip(Rule.RD0_QUORUM, Rule.RD1_VALUE, Rule.RD2_FAST_PATH, Rule.RD3_WAITS);
            return;
        }

        check(Rule.RD0_QUORUM);
        if (!recovery.quorumReached)
        {
            fail(Rule.RD0_QUORUM, "recovery of " + txnId + " at " + recovery.ballot + " decided to " + decision + " with replies from " + recovery.quorum.keySet() + " only");
            return;
        }

        List<RecoverOk> oks = new ArrayList<>();
        for (RecoverReply reply : recovery.quorum.values())
        {
            if (!(reply instanceof RecoverOk) || ((RecoverOk) reply).status == Status.Truncated)
            {
                skip(Rule.RD1_VALUE, Rule.RD2_FAST_PATH, Rule.RD3_WAITS);
                return;
            }
            oks.add((RecoverOk) reply);
        }
        intersectionCases(recovery);

        // RD1 (l.61-85): the outcome a reply that accepted or decided a value determines, as chosen by the paper (the
        // maximum accepted ballot first) or the implementation (the highest phase first); either is permitted
        RecoverOk paper = null, impl = RecoverOk.maxAccepted(oks);
        Ballot bmax = Ballot.ZERO;
        for (RecoverOk ok : oks)
            if (ok.accepted.compareTo(bmax) > 0) bmax = ok.accepted;
        for (RecoverOk ok : oks)
        {
            if (!ok.accepted.equals(bmax) || Phase.of(ok.status).compareTo(Phase.ACCEPT) < 0)
                continue;
            if (paper == null || Phase.of(ok.status).compareTo(Phase.of(paper.status)) > 0)
                paper = ok;
        }
        boolean anyInvalidated = false;
        for (RecoverOk ok : oks)
            anyInvalidated |= ok.status == Status.Invalidated;
        if (paper != null || impl != null || anyInvalidated)
        {
            check(Rule.RD1_VALUE);
            RecoverOk which = paper != null ? paper : impl;
            Phase phase = which == null ? Phase.INVALIDATED : Phase.of(which.status);
            observeCase("case:C-rec-" + (phase == Phase.STABLE ? "1" : phase.isDecided() ? "2" : phase == Phase.ACCEPT ? "3" : "3b"), txnId.toString());
            if (paper != null && impl != null && (paper.status != impl.status || !paper.accepted.equals(impl.accepted)))
                observeCase("case:C-rec-3c", "recovery of " + txnId + ": paper " + outcome(paper) + " implementation " + outcome(impl));
            if (!(permits(paper, executeAt) || permits(impl, executeAt) || (anyInvalidated && executeAt == null)))
                fail(Rule.RD1_VALUE, "recovery of " + txnId + " at " + recovery.ballot + " decided to " + decision + ", but its quorum's replies determine " + (paper == null ? "" : "(paper) " + outcome(paper) + " ") + (impl == null ? "" : "(implementation) " + outcome(impl)) + "; replies " + recovery.quorum);
            skip(Rule.RD2_FAST_PATH, Rule.RD3_WAITS);
            return;
        }

        // only pre-accepted replies: the fast path analysis (l.88-149)
        check(Rule.RD2_FAST_PATH);
        boolean privileged = txnId.hasPrivilegedCoordinator();
        boolean rejected = false;
        for (RecoverOk ok : oks)
            rejected |= ok.supersedingRejects;
        boolean coordinatorInQuorum = recovery.quorum.containsKey(txnId.node);
        if (executeAt != null)
        {
            if (!executeAt.equals(txnId))
            {
                fail(Rule.RD2_FAST_PATH, "recovery of " + txnId + " at " + recovery.ballot + " decided to " + decision + " from pre-accepted replies only (l.108-131 propose t0 or noop); replies " + recovery.quorum);
                return;
            }
            if (rejected)
            {
                fail(Rule.RD2_FAST_PATH, "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 though a reply rejects the fast path (l.97); replies " + recovery.quorum);
                return;
            }
            if (privileged && coordinatorInQuorum)
            {
                fail(Rule.RD2_FAST_PATH, "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 though its privileged coordinator is in the recovery quorum (l.88); replies " + recovery.quorum);
                return;
            }
        }

        Deps waits = waits(recovery, oks);
        if (privileged && coordinatorInQuorum) observeCase("case:C-rec-4", txnId.toString());
        if (rejected) observeCase("case:C-rec-6a", txnId.toString());
        if (!waits.isEmpty()) observeCase(executeAt == null ? "case:C-rec-8-invalidated" : "case:C-rec-8a", txnId.toString());
        else if (executeAt != null) observeCase("case:C-rec-7", txnId.toString());
        if (coordinatorWaits(recovery)) observeCase("case:C-rec-9", txnId.toString());
        // privileged coordinators: counted only if the coordinator replicates every shard (the paper's shardCoord(id, S)
        // is a replica of S; the implementation has one coordinator for all shards)
        boolean countable = !privileged || coordinatorInEveryShard(recovery);
        if (privileged && recovery.request != null) checkPrivilegedCoordinator(txnId, recovery.request.route, "its recovery at " + recovery.ballot);
        if (countable)
        {
            String rejectedShard = fastPathRejected(recovery, oks);
            if (rejectedShard != null) observeCase("case:C-rec-5", txnId.toString());
            else if (minSlack == 0) observeCase("case:C-rec-5b", "recovery of " + txnId + " at " + recovery.ballot + " with no slack in the fast path condition; replies " + recovery.quorum.keySet());
            if (countedCoordinatorReject) observeCase("case:C-rec-6b", txnId.toString());
            if (countedCoordinatorVoteUnknown) observeCase("case:C-rec-6c", txnId.toString());
            if (executeAt == null && !waits.isEmpty() && !rejected && rejectedShard == null && !(privileged && coordinatorInQuorum))
                observeCase("case:C-rec-8b", "recovery of " + txnId + " at " + recovery.ballot + " invalidated after waiting for " + waits.txnIds());
            if (executeAt != null && rejectedShard != null)
            {
                fail(Rule.RD2_FAST_PATH, "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 though the fast path condition fails (l.94) in " + rejectedShard + "; replies " + recovery.quorum);
                return;
            }
            if (executeAt == null && !rejected && rejectedShard == null && !(privileged && coordinatorInQuorum) && !anyMaySupersede(waits, txnId))
            {
                fail(Rule.RD2_FAST_PATH, "recovery of " + txnId + " at " + recovery.ballot + " invalidated though no reply rejects, the fast path condition holds (l.94-100), and nothing it awaited " + waits.txnIds() + " may supersede it (l.120); shards " + shards(recovery) + " (slack " + minSlack + "); awaited " + describeAnywhere(waits) + "; replies " + recovery.quorum);
                return;
            }
        }

        // RD3 (l.116-131): proposing t0 only once every potentially superseding transaction reported is committed without superseding
        if (executeAt == null)
        {
            skip(Rule.RD3_WAITS);
            return;
        }
        check(Rule.RD3_WAITS);
        for (int i = 0 ; i < waits.txnIdCount() ; ++i)
        {
            TxnId wait = waits.txnId(i);
            if (wait.compareTo(txnId) > 0 || !isPlain(wait))
                continue;
            if (!committedWithoutSuperseding(wait, txnId))
                fail(Rule.RD3_WAITS, "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 though " + wait + ", reported to be awaited, is not committed anywhere without superseding it: " + LocalCommands.describe(nodes.values(), wait) + "; replies " + recovery.quorum);
        }
        stableDepsCases(recovery, waits);
        unreportedWpCases(recovery);

        // RD4 (l.128): Accept(b, t0, D) with D containing every reply's deps
        PathConformance.Round accept = path.accepts.get(new Key(txnId, recovery.ballot));
        if (accept == null) skip(Rule.RD4_DEPS);
        else
        {
            check(Rule.RD4_DEPS);
            for (Map.Entry<Id, RecoverReply> e : recovery.quorum.entrySet())
            {
                Deps deps = LatestDeps.mergeProposal(List.of((RecoverOk) e.getValue()), ok -> ok.deps);
                for (int i = 0 ; i < deps.txnIdCount() ; ++i)
                {
                    if (!accept.proposed.contains(deps.txnId(i)))
                    {
                        fail(Rule.RD4_DEPS, "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 with deps " + accept.proposed.txnIds() + " lacking " + deps.txnId(i) + " reported by " + e.getKey() + "; replies " + recovery.quorum);
                        break;
                    }
                }
            }
        }

        // observation (B-rules.md Open question 1): an earlier conflicting transaction undecided (pre-accepted) at a
        // replica of Q, which the optimised W (l.41) would await but the implementation does not
        if (!privileged)
        {
            for (Id q : recovery.quorum.keySet())
            {
                for (Map<TxnId, Fact> facts : facts(nodes.get(q), txnId).values())
                {
                    Fact self = facts.get(txnId);
                    if (self == null || self.owns == null)
                        continue;
                    for (Fact fact : facts.values())
                    {
                        if (fact.phase != Phase.PREACCEPT || fact.txnId.compareTo(txnId) >= 0 || !isPlain(fact.txnId) || fact.owns == null
                            || !fact.owns.intersects(self.owns) || !fact.txnId.witnesses(txnId) || waits.contains(fact.txnId))
                            continue;
                        observeCase("optimised-W-not-awaited", "recovery of " + txnId + " at " + recovery.ballot + " proposed t0 while " + q + " holds " + fact + " pre-accepted");
                        notAwaited.computeIfAbsent(fact.txnId, ignore -> new ArrayList<>()).add(new Key(txnId, recovery.ballot));
                    }
                }
            }
        }
    }

    /** recoveries that proposed t0 without awaiting an earlier pre-accepted conflicting transaction (see above) */
    final Map<TxnId, List<Key>> notAwaited = new HashMap<>();

    /** whether the last fast path analysis counted an unwitnessed coordinator's reject (l.97-99), or an unknown privileged coordinator vote (l.100) */
    private boolean countedCoordinatorReject, countedCoordinatorVoteUnknown;

    /** RP1: the transactions whose privileged coordinator has been checked */
    final java.util.Set<TxnId> privilegedChecked = new java.util.HashSet<>();

    /**
     * RP1 (N l.57, R l.65/l.100: shardCoord(id, S) is a replica of S): a transaction with a privileged coordinator has
     * one coordinator for all its shards in the implementation, so it must replicate every shard of the route
     */
    void checkPrivilegedCoordinator(TxnId txnId, @Nullable FullRoute<?> route, String where)
    {
        if (route == null || !txnId.hasPrivilegedCoordinator() || !inScope(txnId) || !privilegedChecked.add(txnId))
            return;
        check(Rule.RP1_PRIVILEGED_COORDINATOR);
        for (Shard shard : topologies.apply(txnId.epoch()).shards())
        {
            if (!route.intersects(shard.range))
                continue;
            if (!shard.contains(txnId.node))
                fail(Rule.RP1_PRIVILEGED_COORDINATOR, txnId + " has a privileged coordinator that does not replicate " + shard + " of its route " + route + " (seen at " + where + ")");
            else if (!shard.isInFastPath(txnId.node))
                observe("privileged-coordinator-not-elector", txnId + " in " + shard + " (seen at " + where + ")");
        }
    }

    private boolean coordinatorInEveryShard(Recovery recovery)
    {
        for (Shard shard : shards(recovery))
            if (!shard.contains(recovery.txnId.node)) return false;
        return true;
    }

    /** true if some reply came from a later privileged transaction's coordinator reporting it did not witness us (W_all's (id', 0), l.109) */
    private static boolean coordinatorWaits(Recovery recovery)
    {
        for (Map.Entry<Id, RecoverReply> e : recovery.quorum.entrySet())
        {
            Id from = e.getKey();
            if (e.getValue() instanceof RecoverOk && !((RecoverOk) e.getValue()).supersedingCoordRejects.with(id -> from.equals(id.node)).isEmpty())
                return true;
        }
        return false;
    }

    /** the least slack (e_S - rejects) over the shards of the last fast path analysis */
    private int minSlack;

    /** observations made fatal for diagnosis, e.g. to obtain a reproducer (comma separated names) */
    static final String FATAL = System.getProperty("accord.directed.conformanceFatal", "");

    void observeCase(String what, String example)
    {
        observe(what, example);
        if (caseFeatures && what.startsWith("case:") && RunFeatures.current != null)
            RunFeatures.current.onCase(what.substring(5));
        if (!FATAL.isEmpty() && java.util.Arrays.asList(FATAL.split(",")).contains(what) && violation == null)
            violation = new Violation(Rule.OBSERVATION_MADE_FATAL, what + ": " + example);
    }

    private static boolean permits(@Nullable RecoverOk ok, @Nullable Timestamp executeAt)
    {
        if (ok == null)
            return false;
        switch (Phase.of(ok.status))
        {
            case ACCEPT_NOOP: case INVALIDATED: return executeAt == null;
            case ACCEPT: case PRECOMMIT: case COMMIT: case STABLE: return executeAt != null && executeAt.equals(ok.executeAt);
            default: return false;
        }
    }

    private static String outcome(RecoverOk ok)
    {
        return ok.status + "@" + ok.accepted + "=" + ok.executeAt;
    }

    /**
     * @return the transactions the recovery must wait for: those replies report as potentially superseding, less those
     *         any reply reports decided, and those privileged coordinators report they did not witness us
     *         (Recover's simpleWait and laterWitnessedCoordRejects)
     */
    private static Deps waits(Recovery recovery, List<RecoverOk> oks)
    {
        Deps wait = Deps.NONE, noWait = Deps.NONE;
        for (RecoverOk ok : oks)
        {
            wait = wait.with(ok.simpleWait);
            noWait = noWait.with(ok.simpleNoWait);
        }
        wait = wait.without(noWait);
        for (Map.Entry<Id, RecoverReply> e : recovery.quorum.entrySet())
        {
            Id from = e.getKey();
            wait = wait.with(((RecoverOk) e.getValue()).supersedingCoordRejects.with(id -> from.equals(id.node)));
        }
        return wait;
    }

    /**
     * @return a description of the first shard in which the fast path condition fails (l.94), counting a reply's
     *         reject of the fast path if it is a fast path elector, and (l.97-100) one more if a transaction that a
     *         privileged coordinator outside the quorum coordinated did not witness us; or null if none
     */
    private String fastPathRejected(Recovery recovery, List<RecoverOk> oks)
    {
        TxnId txnId = recovery.txnId;
        Deps coordRejects = Deps.NONE;
        for (RecoverOk ok : oks)
            coordRejects = coordRejects.with(ok.supersedingCoordRejects);
        minSlack = Integer.MAX_VALUE;
        countedCoordinatorReject = countedCoordinatorVoteUnknown = false;
        // l.65, l.100 (isCoordIn): a privileged coordinator outside Q counts as a reject unless a reply reports its vote
        Participants<?> coordinatorVotes = null;
        if (txnId.hasPrivilegedCoordinator())
        {
            coordinatorVotes = Participants.empty(txnId);
            for (RecoverOk ok : oks)
                if (ok.coordinatorAcceptsFastPath != null) coordinatorVotes = Participants.merge(coordinatorVotes, (Participants) ok.coordinatorAcceptsFastPath);
        }
        for (Shard shard : shards(recovery))
        {
            int rejects = 0;
            if (coordinatorVotes != null && !coordinatorVotes.intersects(shard.range))
            {
                ++rejects;
                countedCoordinatorVoteUnknown = true;
            }
            for (Map.Entry<Id, RecoverReply> e : recovery.quorum.entrySet())
            {
                if (shard.contains(e.getKey()) && shard.isInFastPath(e.getKey()) && !((RecoverOk) e.getValue()).selfAcceptsFastPath)
                    ++rejects;
            }
            for (int i = 0 ; i < coordRejects.txnIdCount() ; ++i)
            {
                TxnId other = coordRejects.txnId(i);
                if (!recovery.quorum.containsKey(other.node) && shard.isInFastPath(other.node) && coordRejects.participants(other).intersects(shard.range))
                {
                    ++rejects;
                    countedCoordinatorReject = true;
                    break;
                }
            }
            if (shard.rejectsFastPath(txnId, rejects))
                return shard + " (" + rejects + " rejects)";
            minSlack = Math.min(minSlack, shard.fastPathElectorateSize - shard.fastQuorumSize(txnId) - rejects);
        }
        return null;
    }

    /** for diagnosis: each transaction's state at every node */
    private String describeAnywhere(Deps txnIds)
    {
        StringBuilder out = new StringBuilder();
        for (int i = 0 ; i < txnIds.txnIdCount() ; ++i)
        {
            TxnId id = txnIds.txnId(i);
            out.append(id).append(":{");
            for (Node node : nodes.values())
            {
                Command c = LocalCommands.find(node, id, ignore -> true);
                if (c != null) out.append(node.id()).append('=').append(c.saveStatus()).append('@').append(c.executeAt()).append(' ');
            }
            out.append('}');
        }
        return out.toString();
    }

    /** lenient: true if any awaited transaction is held anywhere accepted or decided to execute after txnId (or truncated) */
    private boolean anyMaySupersede(Deps waits, TxnId txnId)
    {
        for (int i = 0 ; i < waits.txnIdCount() ; ++i)
        {
            TxnId wait = waits.txnId(i);
            if (null != LocalCommands.find(nodes.values(), wait, c -> {
                Phase phase = Phase.of(c.status());
                if (phase == Phase.TRUNCATED) return true;
                return (phase == Phase.ACCEPT || phase.isDecided()) && c.executeAt() != null && c.executeAt().compareTo(txnId) > 0;
            }))
                return true;
        }
        return false;
    }

    /** lenient: true if some replica has committed the transaction invalidated, before txnId, or depending on txnId (or truncated it) */
    /**
     * Track C's C-stbl-c cases (C-coverage.md): the proof of Invariant inv:stbl-ms-t, case (c), slow path, "q sends
     * RecoverOK after AcceptOK" (proof.tex l.473-499), as a recovery proposing t0 after its wait reaches it:
     *  - C-stbl-c: an awaited earlier transaction executes after t0 (ts' > t0), so the proposal rests on the recovered
     *    transaction being in its final deps (l.126's dep clause), not on ts' < t0 or noop;
     *  - C-stbl-c-b: as C-stbl-c, and that transaction was itself accepted at a ballot > 0 (re-proposed by a
     *    recovery of its own), so b_q may exceed the ballot of its first commit;
     *  - C-stbl-c-bc: as C-stbl-c-b, and some replica holds a commit of it below the highest ballot it is accepted or
     *    committed at anywhere: the boundary where only a commit at cbal >= b_q (in the implementation: stable deps)
     *    carries the final deps (RA2). States are read at the decision, so a commit overwritten before it is missed.
     */
    private void stableDepsCases(Recovery recovery, Deps waits)
    {
        TxnId txnId = recovery.txnId;
        boolean c = false, b = false, bc = false;
        String example = null;
        for (int i = 0 ; i < waits.txnIdCount() ; ++i)
        {
            TxnId wait = waits.txnId(i);
            if (wait.compareTo(txnId) > 0 || !isPlain(wait))
                continue;
            Timestamp executeAt = LocalCommands.decidedExecuteAt(nodes.values(), wait);
            if (executeAt == null || executeAt.compareTo(txnId) < 0 || LocalCommands.isInvalidated(nodes.values(), wait))
                continue;
            c = true;
            Ballot highest = highestBallot(wait);
            if (highest == null || highest.equals(Ballot.ZERO))
                continue;
            b = true;
            example = wait + " for " + txnId + " at " + recovery.ballot;
            if (LocalCommands.anyMatch(nodes.values(), wait, cmd -> { Phase p = Phase.of(cmd.status()); return (p == Phase.COMMIT || p == Phase.STABLE) && cmd.acceptedOrCommitted() != null && cmd.acceptedOrCommitted().compareTo(highest) < 0; }))
                bc = true;
        }
        if (c) observeCase("case:C-stbl-c", txnId + " at " + recovery.ballot);
        if (b) observeCase("case:C-stbl-c-b", example);
        if (bc) observeCase("case:C-stbl-c-bc", example);
    }

    /**
     * Open question 3 (B-rules.md), observed only: a recovery proposes t0 although a member of its quorum omitted from
     * its WP a later privileged transaction id' that it pre-accepted (voting later than t0') with coordinator deps
     * lacking us, no member of Q reported id' as WP, and id''s coordinator is outside Q: l.97-100 would then count id'
     * at the boundary (the observation does not test the boundary count itself, so it is a superset). If id' later
     * commits on the fast path without us in its deps, the omission mattered ("-then-fast-commit-without-dep", checked
     * at each oracle check; can be made fatal with -Daccord.directed.conformanceFatal for a reproducer).
     */
    private void unreportedWpCases(Recovery recovery)
    {
        for (Map.Entry<TxnId, java.util.Set<Id>> e : recovery.unreportedWp.entrySet())
        {
            TxnId later = e.getKey();
            if (later.node == null || recovery.quorum.containsKey(later.node) || e.getValue().stream().noneMatch(recovery.quorum::containsKey))
                continue;
            boolean reported = recovery.quorum.values().stream().anyMatch(r -> r instanceof RecoverOk && ((RecoverOk) r).supersedingCoordRejects.contains(later));
            if (reported)
                continue;
            observeCase("wp-unreported-coordinator-outside-q-t0-proposed", later + " omitted by " + e.getValue() + " for " + recovery.txnId + " at " + recovery.ballot);
            if (onUnreportedWp != null)
                onUnreportedWp.accept(new Object[] { recovery.txnId, recovery.ballot, later, new java.util.TreeSet<>(e.getValue()), new ArrayList<>(recovery.quorum.keySet()) });
            unreportedWpPending.add(new TxnId[] { recovery.txnId, later });
        }
    }

    /** (measurement, e.g. RarePanel) told of each instance of {@link #unreportedWpCases}: {recovered TxnId, its recovery's Ballot, the later TxnId, the omitting members (Set of Id), the quorum (List of Id)} */
    @Nullable java.util.function.Consumer<Object[]> onUnreportedWp;

    /** (recovered, later) pairs of {@link #unreportedWpCases}, until the later one commits */
    final List<TxnId[]> unreportedWpPending = new ArrayList<>();

    private void checkUnreportedWpPending()
    {
        if (unreportedWpPending.isEmpty())
            return;
        unreportedWpPending.removeIf(pair -> {
            TxnId txnId = pair[0], later = pair[1];
            if (LocalCommands.isInvalidated(nodes.values(), later) || LocalCommands.isInvalidated(nodes.values(), txnId))
                return true;
            if (LocalCommands.decidedExecuteAt(nodes.values(), later) == null)
                return false;
            if (fastCommitted.contains(later) && !LocalCommands.hasCommittedDep(nodes.values(), later, txnId))
                observeCase("wp-unreported-then-fast-commit-without-dep", later + " fast-committed without " + txnId + ": " + LocalCommands.describe(nodes.values(), later));
            return true;
        });
    }

    private boolean committedWithoutSuperseding(TxnId wait, TxnId txnId)
    {
        return null != LocalCommands.find(nodes.values(), wait, c -> {
            Phase phase = Phase.of(c.status());
            switch (phase)
            {
                case INVALIDATED: case TRUNCATED: return true;
                case COMMIT: case STABLE:
                    return (c.executeAt() != null && c.executeAt().compareTo(txnId) < 0) || (c.partialDeps() != null && c.partialDeps().contains(txnId));
                default: return false;
            }
        });
    }

    /*
     * Reporting
     */

    void check(Rule rule)
    {
        ++CHECKED[rule.ordinal()];
        ++stats.conformanceChecked;
    }

    void skip(Rule ... rules)
    {
        for (Rule rule : rules)
        {
            ++SKIPPED[rule.ordinal()];
            ++stats.conformanceSkipped;
        }
    }

    /** rules reported as observations ("lenient:<rule>") rather than violations, for diagnosis (comma-separated) */
    static final String LENIENT = System.getProperty("accord.directed.conformanceLenient", "");

    void fail(Rule rule, String message)
    {
        ++VIOLATED[rule.ordinal()];
        if (hard && rule.provenance == Provenance.FAULT)
        {
            observe("hard:" + rule.name(), message);
            return;
        }
        if (!LENIENT.isEmpty() && java.util.Arrays.asList(LENIENT.split(",")).contains(rule.name()))
        {
            observe("lenient:" + rule.name(), message);
            return;
        }
        if (violation == null)
            violation = new Violation(rule, message);
    }

    static void observe(String what, String example)
    {
        OBSERVED.merge(what, 1L, Long::sum);
        OBSERVED_EXAMPLE.putIfAbsent(what, example);
    }

    @Override
    public void beforeDecision()
    {
        path.beforeDecision();
        checkDecisions();
        checkAwaitAccepts();
        checkUnreportedWpPending();
        if (violation != null)
            throw violation;
    }

    @Override
    public void check()
    {
        path.beforeDecision();
        checkDecisions();
        checkAwaitAccepts();
        checkUnreportedWpPending();
        if (violation != null)
            throw violation;
    }

    /** for diagnosis: the replicas each recovery heard from */
    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder();
        for (Recovery recovery : recoveries.values())
            sb.append(recovery.txnId).append('@').append(recovery.ballot).append(new TreeSet<>(recovery.quorum.keySet())).append(recovery.decided ? " decided" : "").append('\n');
        return sb.toString();
    }
}
