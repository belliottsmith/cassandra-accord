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
import javax.annotation.Nullable;

import accord.local.Command;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Accept;
import accord.messages.Commit;
import accord.messages.Message;
import accord.messages.PreAccept;
import accord.messages.Reply;
import accord.messages.Request;
import accord.messages.StableThenRead;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Participants;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.test.impl.directed.RecoveryConformance.Key;
import accord.test.impl.directed.RecoveryConformance.Rule;
import accord.topology.Shard;

import static accord.primitives.Timestamp.Flag.REJECTED;

/**
 * The normal path's rules for {@link RecoveryConformance} (which owns it, forwards it every event, and reports for it),
 * as message-level forms of the proof's invariants (osdi26/proof.tex, Fig. fig:aux-invs; pseudocode
 * osdi26/code/alg_normal_exec.tex, "N l."):
 *  - {@link Rule#NP1_SLOW_PROPOSAL} (Inv 4 and 7 at ballot 0, N l.56-75): an Accept(0, t, D) is backed by a quorum of
 *    PreAcceptOK(t_q, D_q) the coordinator received, with t0 <= t_q <= t and every D_q within D;
 *  - {@link Rule#NP2_FAST_COMMIT} (Inv 5, N l.66-71): a fast-path commit (StableFastPath at ballot 0, t0) is backed by a
 *    fast quorum of electors' PreAcceptOK(t0, D_q) received, every D_q within D;
 *  - {@link Rule#NP3_ACCEPT_QUORUM} (N l.117-125): a Commit at ballot b after an Accept at b (by the same coordinator)
 *    follows an AcceptOK quorum at b received, and carries the Accept's timestamp;
 *  - {@link Rule#NP4_PREACCEPT_ORDER} (Inv 10, N l.33-37): if a replica sends PreAcceptOK(id, t) and later
 *    PreAcceptOK(id', _, D') for conflicting transactions with t < id'.t0, then id is in D'; and it never sends
 *    PreAcceptOK(id, t) after PreAcceptOK(id') when t < id'.t0.
 * "Within D" is checked per transaction for any key (lenient). Received means delivered to a coordinator that still
 * awaited it, or delivered locally. Key transactions in a single epoch only.
 */
class PathConformance
{
    /** a coordinator's round: the replies it received, and (for Accept) what it proposed */
    static final class Round
    {
        final Map<Id, Reply> received = new LinkedHashMap<>();
        @Nullable Timestamp executeAt;
        Deps proposed = Deps.NONE;
        /** the keys the observed requests' deps cover (a round's requests may be sent at different times, e.g. a fast path's StableThenRead before its Commits) */
        @Nullable Participants<?> covering;
        boolean queued;
        @SuppressWarnings({ "rawtypes", "unchecked" })
        void cover(Participants<?> with)
        {
            covering = covering == null ? with : (Participants<?>) ((Participants) covering).with((Participants) with);
        }

        /** for diagnosis: the requests that contributed to {@link #proposed} */
        final List<String> sources = new ArrayList<>();
    }

    /** a PreAcceptOK a replica sent, in order */
    static final class Vote
    {
        final TxnId txnId;
        final Timestamp witnessedAt;
        final Deps deps;
        final @Nullable Participants<?> keys;

        Vote(TxnId txnId, Timestamp witnessedAt, Deps deps, @Nullable Participants<?> keys)
        {
            this.txnId = txnId;
            this.witnessedAt = witnessedAt;
            this.deps = deps;
            this.keys = keys;
        }
    }

    final RecoveryConformance owner;
    /** PreAccept (ballot 0) and Accept rounds by (txnId, ballot); PreAccept keyed by Ballot.ZERO under PRE */
    final Map<Key, Round> preAccepts = new HashMap<>(), accepts = new HashMap<>(), commits = new HashMap<>();
    /** per replica, the PreAcceptOKs it sent */
    final Map<Id, List<Vote>> votes = new HashMap<>();
    /** the keys and (privileged with deps) coordinator's deps each replica received in PreAccept, by (txnId, replica) */
    final Map<Key, Participants<?>> keysAt = new HashMap<>();
    final Map<Key, Deps> coordinatorDepsAt = new HashMap<>();
    final List<Runnable> pending = new ArrayList<>();

    PathConformance(RecoveryConformance owner)
    {
        this.owner = owner;
    }

    /*
     * Observation (forwarded by the owner)
     */

    void onRequestSent(Id from, Request request)
    {
        if (request instanceof Accept)
        {
            Accept accept = (Accept) request;
            Round round = accepts.computeIfAbsent(new Key(accept.txnId, accept.ballot), ignore -> new Round());
            if (round.executeAt == null) round.executeAt = accept.executeAt;
            if (accept.partialDeps() != null) { round.proposed = round.proposed.with(accept.partialDeps()); round.cover(accept.partialDeps().covering); }
            if (accept.ballot.equals(Ballot.ZERO) && from.equals(accept.txnId.node) && !round.queued)
            {
                round.queued = true;
                pending.add(() -> checkSlowProposal(accept.txnId, round));
            }
        }
        else if (request instanceof StableThenRead && from.equals(request.primaryTxnId().node))
        {
            // the fast path's commit to the replicas it reads from (no ballot: ballot 0, from the original coordinator)
            StableThenRead read = (StableThenRead) request;
            TxnId txnId = read.primaryTxnId();
            if (read.kind == Commit.Kind.StableFastPath && txnId.equals(read.executeAt()))
                owner.onFastCommit(txnId);
            Round round = commits.computeIfAbsent(new Key(txnId, Ballot.ZERO), ignore -> new Round());
            if (round.executeAt == null) round.executeAt = read.executeAt();
            if (read.partialDeps() != null) { round.proposed = round.proposed.with(read.partialDeps()); round.cover(read.partialDeps().covering); }
            round.sources.add("StableThenRead:" + read.kind + ":" + (read.partialDeps() == null ? "null" : read.partialDeps().txnIds()));
            if (!round.queued && read.kind == Commit.Kind.StableFastPath)
            {
                round.queued = true;
                pending.add(() -> checkCommit(from, txnId, Ballot.ZERO, Commit.Kind.StableFastPath, round));
            }
        }
        else if (request instanceof Commit)
        {
            Commit commit = (Commit) request;
            Key key = new Key(commit.txnId, commit.ballot);
            Round round = commits.computeIfAbsent(key, ignore -> new Round());
            if (round.executeAt == null) round.executeAt = commit.executeAt;
            if (commit.partialDeps() != null) { round.proposed = round.proposed.with(commit.partialDeps()); round.cover(commit.partialDeps().covering); }
            if (commit.kind == Commit.Kind.StableFastPath && commit.ballot.equals(Ballot.ZERO) && from.equals(commit.txnId.node) && commit.txnId.equals(commit.executeAt))
                owner.onFastCommit(commit.txnId);
            if (from.equals(commit.txnId.node) && commit.ballot.equals(Ballot.ZERO))
                owner.checkPrivilegedCoordinator(commit.txnId, commit.route, "its coordinator's " + commit.kind);
            round.sources.add("Commit:" + commit.kind + ":" + (commit.partialDeps() == null ? "null" : commit.partialDeps().txnIds()));
            checkDepsPlus(commit);
            if (!round.queued)
            {
                round.queued = true;
                Commit.Kind kind = commit.kind;
                Id sender = from;
                pending.add(() -> checkCommit(sender, commit.txnId, commit.ballot, kind, round));
            }
        }
    }

    void onRequestDelivered(Id to, Request request)
    {
        if (request instanceof PreAccept)
        {
            PreAccept preAccept = (PreAccept) request;
            Key key = new Key(preAccept.txnId, to);
            if (preAccept.partialTxn != null)
                keysAt.put(key, preAccept.partialTxn.keys().toParticipants());
            if (preAccept.partialDeps != null)
                coordinatorDepsAt.put(key, preAccept.partialDeps);
        }
    }

    /** a reply sent by {@code from} (remote or local) to a round of {@code txnId} at {@code ballot} */
    void onReplySent(Id from, TxnId txnId, ProtocolModel.Phase phase, Ballot ballot, Message reply)
    {
        if (phase == ProtocolModel.Phase.PRE_ACCEPT && reply instanceof PreAccept.PreAcceptOk)
            checkPreAcceptOrder(from, txnId, (PreAccept.PreAcceptOk) reply);
    }

    /** a reply received by a coordinator that awaited it */
    void onReplyReceived(Id from, TxnId txnId, ProtocolModel.Phase phase, Ballot ballot, Reply reply)
    {
        if (phase == ProtocolModel.Phase.PRE_ACCEPT && ballot.equals(Ballot.ZERO))
            preAccepts.computeIfAbsent(new Key(txnId, Ballot.ZERO), ignore -> new Round()).received.put(from, reply);
        else if (phase == ProtocolModel.Phase.ACCEPT)
            accepts.computeIfAbsent(new Key(txnId, ballot), ignore -> new Round()).received.put(from, reply);
    }

    void beforeDecision()
    {
        while (!pending.isEmpty())
            pending.remove(0).run();
    }

    /*
     * Rules
     */

    /**
     * NP5 (the medium path's {@code dep^+}: osdi26 medium-path.tex and N l.129-133, R l.69/75): a transaction committed at
     * its t0 carries two dependency sets, {@code dep} (the proposal's) and {@code dep^+} (those the replicas newly
     * computed when answering its Accept); execution waits for both, but recovery's S, W and WP read only {@code dep}
     * (R l.28-40). In the implementation {@code dep^+} is the deps flagged UNSTABLE (TrackStable). So in a Commit at
     * {@code executeAt = t0} following an Accept at the same ballot, a dep {@code < t0} that the Accept did not propose
     * must not be a stable dep: if it were, a later recovery of that dep would count this transaction as having
     * witnessed it before its own vote. Checked per Commit request when sent; transactions without TrackStable and
     * commits without an observed Accept at their ballot are skipped.
     */
    private void checkDepsPlus(Commit commit)
    {
        TxnId txnId = commit.txnId;
        if (commit.partialDeps() == null || !txnId.equals(commit.executeAt)) return;
        // NP6: the same rule for a privileged transaction without the medium path (only with -deps-plus-no-medium-path)
        boolean trackStable = txnId.is(accord.primitives.TxnId.MediumPath.TrackStable);
        Rule rule = trackStable ? Rule.NP5_DEPS_PLUS : Rule.NP6_DEPS_PLUS_NO_MEDIUM_PATH;
        if (!trackStable && !(owner.depsPlusNoMediumPath && txnId.fastPath() != accord.primitives.TxnId.FastPath.Unoptimised)) { owner.skip(Rule.NP5_DEPS_PLUS); return; }
        if (!owner.inScope(txnId)) { owner.skip(rule); return; }
        Round accept = accepts.get(new Key(txnId, commit.ballot));
        if (accept == null) { owner.skip(rule); return; }
        owner.check(rule);
        Deps deps = commit.partialDeps();
        for (TxnId dep : deps.txnIds())
        {
            if (dep.compareTo(txnId) >= 0) continue;
            int i = deps.indexOf(dep);
            if (i < 0 || !deps.isStable(i)) continue;
            if (accept.proposed.contains(dep)) continue;
            owner.fail(rule, txnId + "'s " + commit.kind + " at ballot " + commit.ballot + " (executeAt = t0) carries " + dep
                             + " as a stable dep, but its Accept at that ballot proposed only " + accept.proposed.txnIds()
                             + (trackStable ? " (a dep the Accept round newly found belongs to dep^+: UNSTABLE)"
                                            : " (" + txnId.fastPath() + " without the medium path: the paper's dep^+ has no counterpart, so recovery's S would count it a witness)"));
            return;
        }
    }

    private List<Shard> shards(TxnId txnId)
    {
        ProtocolModel.TxnState txn = owner.model.get(txnId);
        FullRoute<?> route = txn == null ? null : txn.route;
        List<Shard> shards = new ArrayList<>();
        if (route == null)
            return shards;
        for (Shard shard : owner.topologies.apply(txnId.epoch()).shards())
            if (route.intersects(shard.range)) shards.add(shard);
        return shards;
    }

    /** true if every transaction in {@code deps} is in {@code round}'s proposal, considering only keys its observed requests cover */
    private static boolean within(Deps deps, Round round)
    {
        for (int i = 0 ; i < deps.txnIdCount() ; ++i)
        {
            TxnId dep = deps.txnId(i);
            if (round.proposed.contains(dep)) continue;
            if (round.covering != null && deps.participants(dep).intersects(round.covering)) return false;
        }
        return true;
    }

    /** NP1: Inv 4 and 7 at ballot 0 */
    private void checkSlowProposal(TxnId txnId, Round accept)
    {
        Round preAccept = preAccepts.get(new Key(txnId, Ballot.ZERO));
        List<Shard> shards = shards(txnId);
        if (!owner.inScope(txnId) || preAccept == null || shards.isEmpty())
        {
            owner.skip(Rule.NP1_SLOW_PROPOSAL);
            return;
        }
        owner.check(Rule.NP1_SLOW_PROPOSAL);
        Timestamp t = accept.executeAt;
        if (t.compareTo(txnId) < 0)
        {
            owner.fail(Rule.NP1_SLOW_PROPOSAL, txnId + " proposed " + t + " below its t0 at ballot 0");
            return;
        }
        for (Shard shard : shards)
        {
            // a privileged coordinator pre-accepts itself without a (local) PreAccept: its vote is implicit (lenient)
            int count = txnId.hasPrivilegedCoordinator() && shard.contains(txnId.node) && !preAccept.received.containsKey(txnId.node) ? 1 : 0;
            for (Map.Entry<Id, Reply> e : preAccept.received.entrySet())
            {
                if (!shard.contains(e.getKey()) || !(e.getValue() instanceof PreAccept.PreAcceptOk)) continue;
                PreAccept.PreAcceptOk ok = (PreAccept.PreAcceptOk) e.getValue();
                if (ok.witnessedAt.compareTo(t) <= 0 && within(ok.deps, accept)) ++count;
            }
            if (count < shard.slowQuorumSize)
            {
                owner.fail(Rule.NP1_SLOW_PROPOSAL, txnId + " proposed Accept(0, " + t + ", " + accept.proposed.txnIds() + ") without a quorum of " + shard
                                                   + " PreAcceptOKs with t_q <= t and deps within (" + count + " of " + shard.slowQuorumSize + "); received " + preAccept.received);
                return;
            }
        }
    }

    private void checkCommit(Id from, TxnId txnId, Ballot ballot, Commit.Kind kind, Round commit)
    {
        if (!owner.inScope(txnId))
        {
            owner.skip(ballot.equals(Ballot.ZERO) && kind == Commit.Kind.StableFastPath ? Rule.NP2_FAST_COMMIT : Rule.NP3_ACCEPT_QUORUM);
            return;
        }
        Round accept = accepts.get(new Key(txnId, ballot));
        // (B-rules.md Open question 1) an earlier transaction that a recovery proposing t0 did not await, later
        // committed on the medium path: does the recovered transaction's proposal depend on it?
        List<Key> notAwaitedBy = owner.notAwaited.get(txnId);
        if (notAwaitedBy != null && kind == Commit.Kind.StableMediumPath)
        {
            for (Key recovery : notAwaitedBy)
            {
                Round proposal = accepts.get(recovery);
                boolean depends = proposal != null && proposal.proposed.contains(txnId);
                owner.observeCase("optimised-W-not-awaited-then-medium-commit" + (depends ? "" : "-without-dep"), txnId + " committed on the medium path at " + commit.executeAt + " after the recovery of " + recovery.txnId + " at " + recovery.other + " proposed t0 without awaiting it" + (depends ? " (with it in deps)" : " (without it in deps)"));
            }
        }
        if (ballot.equals(Ballot.ZERO) && kind == Commit.Kind.StableFastPath && accept == null)
        {
            // only the original coordinator decides the fast path (others may relay it, e.g. when propagating)
            if (from.equals(txnId.node)) checkFastCommit(txnId, commit);
            else owner.skip(Rule.NP2_FAST_COMMIT);
        }
        else if (accept != null && accept.executeAt != null)
        {
            // the implementation may stabilise a value it learns was already committed (a Commit is ballot-monotone:
            // conformance-plan.md item 4), without an AcceptOK quorum of its own
            owner.observeCase(kind == Commit.Kind.StableMediumPath ? "case:C-np-2" : ballot.equals(Ballot.ZERO) ? "case:C-np-3" : "case:C-np-3r", txnId.toString());
            // likewise a recovery whose replies report the value decided (R l.61-67: commit it, no Accept needed)
            if (committedBefore(txnId, ballot) || anyRedundant(accept) || owner.recoveryLearnedDecision(txnId, ballot)) owner.skip(Rule.NP3_ACCEPT_QUORUM);
            else checkAcceptQuorum(txnId, ballot, accept, commit);
        }
    }

    /** true if a replica answered the Accept round that it already holds a decision (e.g. AcceptRedundant with the committed executeAt) */
    private static boolean anyRedundant(Round accept)
    {
        for (Reply reply : accept.received.values())
            if (reply instanceof Accept.AcceptReply && !((Accept.AcceptReply) reply).isOk()) return true;
        return false;
    }

    /** true if a Commit for txnId was sent at a lower ballot, or any Apply or Read (which carry a decision) */
    private boolean committedBefore(TxnId txnId, Ballot ballot)
    {
        for (Key key : commits.keySet())
            if (key.txnId.equals(txnId) && ((Ballot) key.other).compareTo(ballot) < 0) return true;
        ProtocolModel.TxnState txn = owner.model.get(txnId);
        if (txn == null)
            return false;
        for (Ballot b : txn.ballots())
        {
            for (ProtocolModel.Phase phase : new ProtocolModel.Phase[]{ ProtocolModel.Phase.APPLY, ProtocolModel.Phase.READ })
            {
                ProtocolModel.PhaseState state = txn.get(b, phase);
                if (state != null && !state.sent.isEmpty()) return true;
            }
        }
        return false;
    }

    /** NP2: Inv 5 */
    private void checkFastCommit(TxnId txnId, Round commit)
    {
        Round preAccept = preAccepts.get(new Key(txnId, Ballot.ZERO));
        List<Shard> shards = shards(txnId);
        if (preAccept == null || shards.isEmpty())
        {
            owner.skip(Rule.NP2_FAST_COMMIT);
            return;
        }
        owner.check(Rule.NP2_FAST_COMMIT);
        owner.observeCase("case:C-np-1", txnId.toString());
        if (!txnId.equals(commit.executeAt))
        {
            owner.fail(Rule.NP2_FAST_COMMIT, txnId + " committed on the fast path at " + commit.executeAt);
            return;
        }
        for (Shard shard : shards)
        {
            // a privileged coordinator's own vote is implicit (N l.21-25: it proposes t0 only if it may), not a reply
            boolean implicit = txnId.hasPrivilegedCoordinator() && shard.contains(txnId.node) && shard.isInFastPath(txnId.node) && !preAccept.received.containsKey(txnId.node);
            int count = implicit ? 1 : 0;
            for (Map.Entry<Id, Reply> e : preAccept.received.entrySet())
            {
                if (!shard.contains(e.getKey()) || !shard.isInFastPath(e.getKey()) || !(e.getValue() instanceof PreAccept.PreAcceptOk)) continue;
                PreAccept.PreAcceptOk ok = (PreAccept.PreAcceptOk) e.getValue();
                if (ok.witnessedAt.equals(txnId) && within(ok.deps, commit)) ++count;
            }
            if (count == shard.fastQuorumSize(txnId)) owner.observeCase("case:C-np-1b", txnId.toString());
            if (count < shard.fastQuorumSize(txnId))
            {
                owner.fail(Rule.NP2_FAST_COMMIT, txnId + " committed on the fast path (deps " + commit.proposed.txnIds() + ") without a fast quorum of " + shard
                                                 + " electors voting t0 with deps within (" + count + " of " + shard.fastQuorumSize(txnId) + "); commits " + commit.sources + "; received " + preAccept.received);
                return;
            }
        }
    }

    /** NP3: N l.117-125 */
    private void checkAcceptQuorum(TxnId txnId, Ballot ballot, Round accept, Round commit)
    {
        List<Shard> shards = shards(txnId);
        if (shards.isEmpty())
        {
            owner.skip(Rule.NP3_ACCEPT_QUORUM);
            return;
        }
        owner.check(Rule.NP3_ACCEPT_QUORUM);
        if (!accept.executeAt.equals(commit.executeAt))
        {
            owner.fail(Rule.NP3_ACCEPT_QUORUM, txnId + " committed at " + ballot + " with " + commit.executeAt + " after proposing " + accept.executeAt);
            return;
        }
        for (Shard shard : shards)
        {
            int count = 0;
            for (Map.Entry<Id, Reply> e : accept.received.entrySet())
            {
                if (shard.contains(e.getKey()) && e.getValue() instanceof Accept.AcceptReply && ((Accept.AcceptReply) e.getValue()).isOk())
                    ++count;
            }
            if (count < shard.slowQuorumSize)
            {
                owner.fail(Rule.NP3_ACCEPT_QUORUM, txnId + " committed at " + ballot + " without an AcceptOK quorum of " + shard + " (" + count + " of " + shard.slowQuorumSize + "); received " + accept.received);
                return;
            }
        }
    }

    /** NP4: Inv 10 */
    private void checkPreAcceptOrder(Id from, TxnId txnId, PreAccept.PreAcceptOk ok)
    {
        Participants<?> keys = keysAt.get(new Key(txnId, from));
        List<Vote> sent = votes.computeIfAbsent(from, ignore -> new ArrayList<>());
        Vote vote = new Vote(txnId, ok.witnessedAt, ok.deps, keys);
        if (!owner.inScope(txnId) || keys == null || ok.witnessedAt.is(REJECTED))
        {
            owner.skip(Rule.NP4_PREACCEPT_ORDER);
            sent.add(vote);
            return;
        }
        owner.check(Rule.NP4_PREACCEPT_ORDER);
        Node node = owner.nodes.get(from);
        for (Vote earlier : sent)
        {
            if (earlier.txnId.equals(txnId) || earlier.keys == null || earlier.witnessedAt.is(REJECTED) || !RecoveryConformance.isPlain(earlier.txnId))
                continue;
            if (!earlier.keys.intersects(keys) || !earlier.txnId.witnesses(txnId) || !txnId.witnesses(earlier.txnId))
                continue;
            // an earlier vote below our t0 must be among our deps (unless the replica knows it decided, so may elide it)
            if (earlier.witnessedAt.compareTo(txnId) < 0 && !ok.deps.contains(earlier.txnId) && !knownDecided(node, earlier.txnId, txnId))
                owner.fail(Rule.NP4_PREACCEPT_ORDER, from + " voted " + earlier.witnessedAt + " for " + earlier.txnId + " then sent PreAcceptOK(" + txnId + ", " + ok.witnessedAt + ") without it in deps " + ok.deps.txnIds());
            // a vote below an earlier-voted transaction's t0 must not follow it
            if (ok.witnessedAt.compareTo(earlier.txnId) < 0)
                owner.fail(Rule.NP4_PREACCEPT_ORDER, from + " sent PreAcceptOK(" + txnId + ", " + ok.witnessedAt + ") after PreAcceptOK(" + earlier.txnId + ", " + earlier.witnessedAt + ") though " + ok.witnessedAt + " < " + earlier.txnId);
        }
        sent.add(vote);
    }

    /**
     * true if the replica holds {@code txnId} invalidated, truncated or decided: the implementation may then elide it
     * from later deps (e.g. a decided transaction covered transitively by a later one that depends on it, which
     * {@link ReplicaAgreement} also accepts), a permitted divergence from l.37
     */
    private static boolean knownDecided(Node node, TxnId txnId, Timestamp bound)
    {
        return null != LocalCommands.find(node, txnId, c -> {
            RecoveryConformance.Phase phase = RecoveryConformance.Phase.of(c.status());
            return phase == RecoveryConformance.Phase.INVALIDATED || phase == RecoveryConformance.Phase.TRUNCATED || phase.isDecided();
        });
    }
}
