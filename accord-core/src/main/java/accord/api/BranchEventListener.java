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

package accord.api;

import javax.annotation.Nullable;

import accord.primitives.TxnId;

/**
 * Notified when the protocol takes certain decisions (branches) of interest, e.g. how a recovery coordinator
 * proceeds given the replies it received. Intended for testing (to measure coverage of protocol behaviours, and to
 * guide the exploration of simulations), so call sites pass only values they already have to hand, and the default
 * implementation does nothing.
 */
public interface BranchEventListener
{
    enum Branch
    {
        // replica votes in PreAccept (incl. on behalf of recovery)
        PREACCEPT_VOTE_FAST,
        PREACCEPT_VOTE_LATER,
        PREACCEPT_VOTE_EXPIRED,

        // coordinator: PreAccept replies included a REJECTED vote (whether or not the coordinator may ignore it)
        PREACCEPT_REJECTED_VOTE,

        // coordinator: a privileged coordinator failed to commit its own fast path vote locally
        PRIVILEGED_LOCAL_COMMIT_FAILED,

        // replica: a re-Accept proposed a later executeAt without changing status (so must still raise maxConflicts)
        REACCEPT_LATER_EXECUTE_AT,
        // replica: a StableFastPath commit arrived after a recovery ballot was promised (so must be rejected)
        STABLE_FAST_PATH_AFTER_PROMISE,

        // coordinator: outcome of an Accept round
        PROPOSE_FAST_QUORUM_MEDIUM_PATH,
        PROPOSE_STABILISE,

        // replica: replying to BeginRecovery (for the transaction being recovered), per conflicting transaction visited
        RECOVER_REPLY_ALREADY_ACCEPTED,
        RECOVER_REPLY_REJECT_EARLIER_NOT_WITNESSING,
        RECOVER_REPLY_REJECT_LATER_NOT_WITNESSING,
        RECOVER_REPLY_REJECT_SYNC_POINT,
        RECOVER_REPLY_WAIT_ACCEPTED,
        // an earlier transaction that witnessed us in its proposed, not yet stable, deps, and may execute after us
        RECOVER_REPLY_WAIT_UNSTABLE_DEP,
        RECOVER_REPLY_WAIT_PRIVILEGED,
        RECOVER_REPLY_WAIT_SYNC_POINT,
        RECOVER_REPLY_NO_WAIT_STABLE,
        RECOVER_REPLY_NO_WAIT_INVALIDATED,
        RECOVER_REPLY_COORD_REJECTS,
        RECOVER_REPLY_COORD_DEP,
        // we are the privileged coordinator of a later transaction: having voted for its fast path, or not; or recovering it
        RECOVER_REPLY_SELF_COORD_VOTED,
        RECOVER_REPLY_SELF_COORD_NOT_VOTED,
        RECOVER_REPLY_SELF_COORD_RECOVERY,

        // replica: replying to RecoverAwait for a transaction that may execute after the recovering transaction
        RECOVER_AWAIT_REPLY_WITNESSED,
        RECOVER_AWAIT_REPLY_UNSTABLE_DEP,
        RECOVER_AWAIT_REPLY_REJECT,

        // recovery coordinator: lifecycle (each attempt is paired: a retry stops one attempt and starts another)
        RECOVERY_STARTED,
        RECOVERY_STOPPED,

        // recovery coordinator: how it proceeds given the replies to BeginRecovery
        RECOVER_FOUND_INVALIDATED,
        RECOVER_FOUND_ACCEPTED_INVALIDATE,
        RECOVER_FOUND_APPLIED,
        RECOVER_FOUND_STABLE,
        RECOVER_FOUND_COMMITTED,
        RECOVER_FOUND_ACCEPTED,
        RECOVER_FOUND_ACCEPTED_KNOWN_COMMITTED,
        RECOVER_FOUND_ACCEPTED_INCOMPLETE_INVALIDATE,
        RECOVER_ALL_TRUNCATED,
        RECOVER_REJECT_COORDINATOR_IN_QUORUM,
        RECOVER_REJECT_SUPERSEDING,
        RECOVER_REJECT_INFERRED,
        RECOVER_INFERRED_FAST_PATH,
        RECOVER_AWAIT_SIMPLE,
        RECOVER_AWAIT_COORD_REJECTS,
        // the inferred fast path relies on the vote of a later privileged coordinator not in the recovery quorum
        RECOVER_RELIES_ON_COORD_VOTE,
        RECOVER_AWAITED_ACCEPT,
        RECOVER_AWAITED_UNKNOWN_RETRY,
        RECOVER_AWAITED_REJECT,
        RECOVER_PROPOSE_TXNID,

        // epochs and topology changes (situations where faults of later epochs live, reported whether or not they occur)
        // recovery coordinator: a later privileged coordinator that did not witness us is not a fast path elector of
        // the shard in our epoch (so its rejection may not be inferred)
        RECOVER_COORD_REJECT_NOT_ELECTOR,
        // invalidation coordinator: relaying what it witnessed to recovery, some shard is final without our promise
        INVALIDATE_SHARD_NOT_PROMISED,
        // coordinator: a replica replied to Apply (of a sync point) that it lacks the epochs to apply it
        PERSIST_INSUFFICIENT_EPOCHS,
        // max conflict coordinator (e.g. of a bootstrap): a replica reported a newer epoch than those we queried
        MAX_CONFLICT_NEWER_EPOCH,
    }

    default void on(Branch branch, @Nullable TxnId txnId) {}

    BranchEventListener NOOP = new BranchEventListener() {};
}
