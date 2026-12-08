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

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.BranchEventListener;
import accord.api.ProtocolModifiers;
import accord.api.ProtocolModifiers.Faults;
import accord.api.ProtocolModifiers.Faults.Fault;
import accord.api.ProtocolModifiers.ReplicaExecution;
import accord.api.ProtocolModifiers.FastExecution;
import accord.burn.BurnTestBase;
import accord.burn.BurnTestBase.ProtocolConfig;
import accord.burn.SimulationException;
import accord.primitives.TxnId.FastPath;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
import static accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithoutDeps;
import static accord.primitives.TxnId.FastPath.Unoptimised;
import static accord.primitives.TxnId.MediumPath.NoMediumPath;
import static accord.primitives.TxnId.MediumPath.TrackStable;

/**
 * Measures how quickly known faults are detected, for each of a number of search modes (e.g. the clocked burn test,
 * the directed burn test, the directed burn test with exploration). All configurations run in the same JVM, so that
 * we do not waste CPU budget on repeated JIT compilation.
 *
 * Each configuration is a {@link ProtocolConfig} (restricting the randomised protocol configuration) and a set of
 * {@link Fault}s to enable. The {@code control} configuration avoids every fault we know of, so any failure it reports
 * is either a false positive of our validation, or a new bug.
 *
 * Configurations are grouped by their role in evaluation ({@link Group}); {@link ParallelBench} runs trials in parallel
 * JVMs and estimates rates of detection with confidence intervals.
 *
 * Usage: FaultBench [-configs a,b,...|@group,...] [-modes clocked,directed,explore,guided,graph] [-trials N] [-budget-seconds S]
 *                   [-max-runs N] [-loop-seed S] [-replays N] [-flips-per-run N] [-cost-aware B] [-liveness-detects B]
 *                   [-unrewarded token,...|@unseen-sites] [scenario options, see {@link ScenarioOptions}]
 *
 * Every detection is checked for attribution (see {@link #unattributed}): the same genome must pass with the same
 * protocol configuration but none of the faults, and some fault must have been activated. A detection that is not
 * attributable is still reported (and counted), with its summary prefixed by {@link #UNATTRIBUTED}.
 */
public class FaultBench
{
    private static final Logger logger = LoggerFactory.getLogger(FaultBench.class);

    static
    {
        // the discard pre-accept deps faults require this to be disabled, so we disable it for all configurations for consistency
        ProtocolModifiers.Configure.setFilterDuplicateDependenciesFromAcceptReply(false);
        Coverage.install();
    }

    /** (initialises this class: its ProtocolModifiers configuration must precede any use of the configuration) */
    static void init() {}

    static final FastPath[] PRIVILEGED = { Unoptimised, PrivilegedCoordinatorWithoutDeps, PrivilegedCoordinatorWithDeps };

    static class Config
    {
        final String name;
        final String description;
        final Supplier<ProtocolConfig> protocol;
        final Set<Fault> faults;
        /** the role of the configuration in evaluating search strategies (see {@link Group}) */
        Group group = Group.OTHER;
        /**
         * scenario options this configuration needs (e.g. {@code -keys 2} for a fault on multi shard transactions),
         * which {@link ParallelBench} appends to the options it is given; empty if none
         */
        String options = "";

        Config(String name, String description, Supplier<ProtocolConfig> protocol, Set<Fault> faults)
        {
            this.name = name;
            this.description = description;
            this.protocol = protocol;
            this.faults = faults;
        }

        void apply()
        {
            BurnTestBase.protocolConfig = protocol.get();
            Faults.unsafeSet(faults);
        }

        @Override
        public String toString()
        {
            return name + "{" + protocol.get() + ", faults=" + faults + "}";
        }
    }

    static ProtocolConfig safe()
    {
        return new ProtocolConfig().fastPaths(Unoptimised).replicaExecution(ReplicaExecution.NONE);
    }

    static ProtocolConfig privilegedSingleKey()
    {
        return new ProtocolConfig().fastPaths(PRIVILEGED).privilegedOnlySingleKey(true).replicaExecution(ReplicaExecution.NONE);
    }

    /**
     * The role of a configuration in evaluating search strategies. We measure a strategy's generality mainly on
     * {@link #UNSEEN} faults, for which no fault-specific steering has been written, as detections of {@link #TUNED}
     * faults are flattered by steering designed after studying them.
     */
    enum Group
    {
        /** no known fault is enabled: any failure is a false positive or a new bug */
        CONTROL,
        /** faults that steering, oracles or analysis were designed around */
        TUNED,
        /** faults that no steering or oracle was designed around (keep it so: build only general mechanisms for them) */
        UNSEEN,
        /**
         * a second held-out set, built separately from the other tracks (as {@link #UNSEEN}: build only general
         * mechanisms for them, and report guided search on them with {@code -unrewarded @heldout2-sites})
         */
        HELDOUT2,
        /** faults argued (see plans/archive/PLAN-checkpoints-1-17.md) to be unable to cause harm within the scope of our scenarios */
        UNREACHABLE,
        /** faults that need topology changes (see {@link EpochChanges}); as {@link #UNSEEN}, no steering was designed for them */
        EPOCH,
        OTHER
    }

    static final Map<String, Config> CONFIGS = new LinkedHashMap<>();
    static
    {
        add("control", "avoids all known faults", FaultBench::safe);
        // (the user's decision 2026-12-08 (3); Track R, R-coverage.md A.1: control never uses a privileged fast path) the
        // fast and medium paths drawn per run by the random protocol setup over its full range (-full-random-setup:
        // {Unoptimised}, with one privileged variant, or with both, each 1/3; any medium path set, the full one too)
        add("control-privileged", "as control, with the fast paths (privileged with and without deps) and medium paths drawn per run by the full random protocol setup",
            () -> new ProtocolConfig().replicaExecution(ReplicaExecution.NONE));
        add("instability", "execute without stabilising", FaultBench::safe, Fault.TXN_INSTABILITY);
        add("discard-preaccept-deps", "only Accept round dependencies are retained", FaultBench::safe, Fault.TXN_DISCARD_PREACCEPT_DEPS);
        add("medium-path-quorum", "fast quorum medium path uses privileged coordinator quorum sizes",
            // (its switch also turns on FAST_QUORUM_MEDIUM_PATH's, ProtocolModifiers.Faults.set, whose activations Propose
            //  counts under that name when the privileged condition does not hold: so both are this config's faults, for
            //  attribution; the switches set are identical. Track BC, B-rules.md Request 25)
            FaultBench::privilegedSingleKey, Fault.PRIVILEGED_FAST_QUORUM_MEDIUM_PATH, Fault.FAST_QUORUM_MEDIUM_PATH);
        add("fast-quorum-medium-path", "Propose skips Stabilise on Accept(SLOW) when a fast quorum accepts",
            FaultBench::safe, Fault.FAST_QUORUM_MEDIUM_PATH);
        add("privileged-coord-wp", "privileged coordinator fails to report later transaction in BeginRecovery WP set",
            FaultBench::privilegedSingleKey, Fault.PRIVILEGED_COORD_RECOVERY_WP);
        add("recover-await-committed", "Recover awaits Committed deps rather than Stable deps for simpleWait",
            FaultBench::safe, Fault.RECOVER_AWAIT_COMMITTED_DEPS);
        add("committed-no-wait", "BeginRecovery adds COMMITTED/ACCEPTED earlier txn with IS_PROPOSED_OR_STABLE_DEP to simpleNoWait",
            FaultBench::safe, Fault.BEGIN_RECOVERY_COMMITTED_NO_WAIT);
        add("propose-no-mark-unstable", "Propose does not mark Accept-only deps < txnId as UNSTABLE under TrackStable",
            FaultBench::safe, Fault.PROPOSE_NO_MARK_UNSTABLE);
        add("privileged-ignore-coord-deps", "LatestDeps.mergeProposal ignores coordinatedDeps for DepsFromCoordinator",
            FaultBench::privilegedSingleKey, Fault.PRIVILEGED_RECOVERY_IGNORE_COORD_DEPS);
        add("stable-fast-ignore-promised", "Commands.commit/validate does not reject StableFastPath when promised > 0 or intersect UNSTABLE",
            FaultBench::privilegedSingleKey, Fault.STABLE_FAST_PATH_IGNORE_PROMISED);
        add("privileged-commit-fail-stable", "ExecuteTxn sends Stable on failure even when privileged coordinator local commit failed",
            FaultBench::privilegedSingleKey, Fault.PRIVILEGED_COMMIT_FAILURE_SENDS_STABLE);
        add("privileged-skip-earlier-wait", "BeginRecovery does not wait for earlier PreAccepted/NotAccepted when privileged",
            FaultBench::privilegedSingleKey, Fault.PRIVILEGED_SKIP_EARLIER_WAIT);
        add("recover-accept-skip-wait", "Recover proposes immediately on InferredFastPath.Accept without awaiting simpleWait",
            FaultBench::privilegedSingleKey, Fault.RECOVER_ACCEPT_SKIP_WAIT);
        add("not-accept-precommitted", "Commands.maybeRejectAccept allows NotAccept when already PreCommitted",
            FaultBench::safe, Fault.NOT_ACCEPT_PRECOMMITTED);
        add("medium-path-quorum-fixed", "as medium-path-quorum, without the fault (for attribution)",
            FaultBench::privilegedSingleKey);
        add("privileged-multi-key", "privileged coordinator optimisation with multi key (and so potentially multi shard) transactions",
            () -> new ProtocolConfig().fastPaths(PRIVILEGED).replicaExecution(ReplicaExecution.NONE), Fault.PRIVILEGED_MULTI_SHARD);
        add("privileged-multi-key-fixed", "as privileged-multi-key, without the fault (a control for privileged multi key transactions)",
            () -> new ProtocolConfig().fastPaths(PRIVILEGED).replicaExecution(ReplicaExecution.NONE));
        // (ungrouped, OTHER, since 2026-12-08: an invalid configuration, see replica-execution-fixed; TUNED has replica-execution-detects)
        add("replica-execution", "replica execution of all single key writes, without data store detection of future reads (an invalid configuration: ungrouped)",
            () -> safe().replicaExecution(ReplicaExecution.ALL).dataStoreDetectsFutureReads(false), Fault.REPLICA_EXECUTION);
        // (Track BC, Request 21) not a control: ReplicaExecution.ALL without dataStoreDetectsFutureReads is the configuration
        // Configure.validate forbids ("the read may race with its own write"), reachable only through the fault's flag; it
        // fails with the timed data store (-data-latency: plans/tracks/B-rules.md, "The timed data store"), so it is ungrouped;
        // replica-execution-detects-fixed is the valid control
        add("replica-execution-fixed", "as replica-execution, without the fault's code sites (for attribution; an invalid configuration, not a control)",
            () -> safe().replicaExecution(ReplicaExecution.ALL).dataStoreDetectsFutureReads(false));
        // (Track BC, Request 19) the configuration the implementation requires for ReplicaExecution.ALL: the list store
        // detects future reads (per key, the latest write's timestamp with its unique HLC, checked by ListData.validateReply;
        // plans/tracks/B-rules.md, "dataStoreDetectsFutureReads and the list store"), and writes bypass the safe store
        add("replica-execution-detects", "replica execution of all single key writes, with data store detection of future reads, writes bypassing the safe store",
            () -> safe().replicaExecution(ReplicaExecution.ALL).dataStoreDetectsFutureReads(true).fastWriteExecution(FastExecution.MAY_BYPASS_SAFESTORE), Fault.REPLICA_EXECUTION);
        add("replica-execution-detects-fixed", "as replica-execution-detects, without the fault (a control: replica execution as the implementation permits it)",
            () -> safe().replicaExecution(ReplicaExecution.ALL).dataStoreDetectsFutureReads(true).fastWriteExecution(FastExecution.MAY_BYPASS_SAFESTORE));
        // faults reintroducing bugs fixed alongside the directed burn test (see ProtocolModifiers.Faults); those that
        // need topology changes, multiple epochs, pruning or journal compaction are omitted, as we do not exercise them
        add("reaccept-keeps-max-conflicts", "a re-Accept at a later executeAt without a status change does not raise maxConflicts",
            FaultBench::safe, Fault.REACCEPT_KEEPS_MAX_CONFLICTS);
        add("recover-coord-vote-wait-rf", "Recover waits on a later privileged coordinator's vote only if its fast quorum needs every replica, not every elector",
            FaultBench::privilegedSingleKey, Fault.RECOVER_COORD_VOTE_WAIT_USES_RF);
        add("latest-deps-tie-keeps-left", "LatestDeps keeps the left entry on a PreAccept phase tie, so may prefer DepsUnknown to DepsFromCoordinator",
            FaultBench::privilegedSingleKey, Fault.LATEST_DEPS_TIE_KEEPS_LEFT);
        add("latest-deps-drops-coord-deps", "LatestDeps keeps only the coordinatedDeps of the entry that wins a reduction",
            FaultBench::privilegedSingleKey, Fault.LATEST_DEPS_DROPS_COORDINATOR_DEPS);
        add("recover-skips-unstable-dep", "BeginRecovery does not wait on an earlier ACCEPTED/COMMITTED dependency that witnessed us and may execute after us",
            FaultBench::safe, Fault.RECOVER_SKIPS_UNSTABLE_EARLIER_DEP);
        add("recover-await-unstable-dep", "RecoverAwait treats an UNSTABLE dependency as witnessing the recovering transaction",
            () -> privilegedSingleKey().mediumPaths(TrackStable), Fault.RECOVER_AWAIT_ACCEPTS_UNSTABLE_DEP); // only TrackStable marks deps UNSTABLE
        add("track-stable-fixed", "as recover-await-unstable-dep, without the fault (for attribution)",
            () -> privilegedSingleKey().mediumPaths(TrackStable));
        add("ready-to-execute-skips-newest", "CommandsForKey.hasUniqueHlcAndIsReadyToExecute never examines the newest entry",
            FaultBench::safe, Fault.READY_TO_EXECUTE_SKIPS_NEWEST);
        add("rejected-no-medium-path", "a NoMediumPath coordinator ignores a REJECTED vote, and may commit a REJECTED executeAt on the slow path",
            () -> safe().mediumPaths(NoMediumPath), Fault.REJECTED_IGNORED_WITHOUT_MEDIUM_PATH);
        add("no-medium-path-fixed", "as rejected-no-medium-path, without the fault (for attribution)",
            () -> safe().mediumPaths(NoMediumPath));
        add("propagate-defines-at-zero", "Propagate of a recovered PreCommitted/Committed transaction does not install its definition at the home store",
            FaultBench::safe, Fault.PROPAGATE_DEFINES_AT_ZERO_BALLOT);
        // the second held-out set (descriptions are kept outside the repository)
        add("h2-01", "held-out", FaultBench::safe, Fault.H2_01);
        add("h2-02", "held-out", FaultBench::safe, Fault.H2_02);
        add("h2-03", "held-out", FaultBench::safe, Fault.H2_03);
        add("h2-04", "held-out", FaultBench::safe, Fault.H2_04);
        add("h2-05", "held-out", FaultBench::safe, Fault.H2_05);
        add("h2-06", "held-out", FaultBench::safe, Fault.H2_06);
        add("h2-07", "held-out", FaultBench::safe, Fault.H2_07);
        add("h2-08", "held-out", FaultBench::safe, Fault.H2_08);
        add("h2-09", "held-out", FaultBench::safe, Fault.H2_09);
        add("h2-10", "held-out", FaultBench::safe, Fault.H2_10);
        add("h2-11", "held-out", FaultBench::safe, Fault.H2_11);
        add("h2-12", "held-out", FaultBench::safe, Fault.H2_12);
        add("h2-13", "held-out", FaultBench::safe, Fault.H2_13);
        add("h2-14", "held-out", FaultBench::privilegedSingleKey, Fault.H2_14);
        add("h2-15", "held-out", FaultBench::privilegedSingleKey, Fault.H2_15);
        add("h2-16", "held-out", FaultBench::safe, Fault.H2_16);
        add("h2-17", "held-out", () -> safe().mediumPaths(TrackStable), Fault.H2_17);
        add("h2-18", "held-out", FaultBench::safe, Fault.H2_18);
        add("h2-19", "held-out", FaultBench::safe, Fault.H2_19);
        add("h2-20", "held-out", FaultBench::safe, Fault.H2_20);
        add("h2-21", "held-out", FaultBench::safe, Fault.H2_21);
        add("h2-22", "held-out", FaultBench::safe, Fault.H2_22);
        add("h2-23", "held-out", () -> privilegedSingleKey().mediumPaths(TrackStable), Fault.H2_23);
        add("h2-24", "held-out", FaultBench::privilegedSingleKey, Fault.H2_24);
        // with epoch changes (see EpochChanges), for faults that need them; each config carries -epoch-changes
        add("control-epochs", "as control, with epoch changes", FaultBench::safe);
        add("privileged-epochs-fixed", "as medium-path-quorum-fixed, with epoch changes (for attribution)", FaultBench::privilegedSingleKey);
        add("recover-rejects-for-non-elector", "recovery infers a fast path reject from a later privileged coordinator that is not a fast path elector in our epoch",
            FaultBench::privilegedSingleKey, Fault.RECOVER_REJECTS_FOR_NON_ELECTOR);
        add("max-conflict-ignores-newer-epoch", "CoordinateMaxConflict does not query the quorums of a newer epoch reported by a replica",
            FaultBench::safe, Fault.MAX_CONFLICT_IGNORES_NEWER_EPOCH);
        add("max-conflict-epoch-major-merge", "max conflicts are merged using epoch-major Timestamp.max, so the highest hlc may be dropped",
            FaultBench::safe, Fault.MAX_CONFLICT_EPOCH_MAJOR_MERGE);
        add("persist-insufficient-epochs-final", "Persist treats an InsufficientEpochs Apply reply as final, so stops accounting for the replica",
            FaultBench::safe, Fault.PERSIST_INSUFFICIENT_EPOCHS_IS_FINAL);
        add("invalidate-requires-promises", "Invalidate requires a promise from every shard, even one final only by a truncated decision",
            FaultBench::safe, Fault.INVALIDATE_REQUIRES_PROMISES);
        add("random", "the default randomised configuration (includes all live faults)", () -> ProtocolConfig.RANDOM,
            Fault.PRIVILEGED_FAST_QUORUM_MEDIUM_PATH, Fault.PRIVILEGED_COORD_RECOVERY_WP);

        group(Group.CONTROL, "control", "control-privileged", "medium-path-quorum-fixed", "no-medium-path-fixed", "track-stable-fixed",
              "privileged-multi-key-fixed", "replica-execution-detects-fixed");
        group(Group.TUNED, "instability", "discard-preaccept-deps", "medium-path-quorum", "fast-quorum-medium-path",
              "privileged-coord-wp", "recover-await-committed", "committed-no-wait", "propose-no-mark-unstable",
              "stable-fast-ignore-promised", "privileged-commit-fail-stable", "privileged-skip-earlier-wait",
              "recover-accept-skip-wait", "not-accept-precommitted", "privileged-multi-key",
              // (the user's decision, 2026-12-08: TUNED's replica-execution is redefined on the valid pair; the old
              //  replica-execution and replica-execution-fixed run ReplicaExecution.ALL without dataStoreDetectsFutureReads,
              //  the configuration Configure.validate forbids, so they are ungrouped (OTHER), kept for old reproducers and
              //  FaultFunnels; replica-execution-detects' fault is reached in our runs only under the timed data store,
              //  -data-latency: KnownDetections.SCHEDULE_PINNED; Track A R72)
              "replica-execution-detects",
              // detected only once an oracle was written for it (checkpoint 14)
              "rejected-no-medium-path");
        group(Group.UNSEEN, "reaccept-keeps-max-conflicts", "recover-coord-vote-wait-rf", "recover-skips-unstable-dep",
              "recover-await-unstable-dep", "ready-to-execute-skips-newest", "propagate-defines-at-zero");
        group(Group.UNREACHABLE, "privileged-ignore-coord-deps", "latest-deps-tie-keeps-left", "latest-deps-drops-coord-deps",
              // its faulty branch needs a shard final only by a truncated decision (InvalidationShardTracker.hasDecision
              // without a promise, while the highest untruncated knowledge is PreAccepted), so truncation, i.e. GC
              "invalidate-requires-promises",
              // reached (activated), but the max conflict bootstrap obtains is used only for its sync point's epoch-major
              // TxnId(minEpoch, minHlc), which a dropped earlier-epoch hlc cannot order wrongly; its harm (per its
              // regression test) is in rebootstrap's uniqueNow(hlc), so needs restarts
              "max-conflict-epoch-major-merge");
        group(Group.HELDOUT2, "h2-03", "h2-04", "h2-05", "h2-06", "h2-07", "h2-09", "h2-10", "h2-12",
              "h2-13", "h2-14", "h2-15", "h2-16", "h2-17", "h2-18", "h2-22", "h2-23");
        group(Group.EPOCH, "recover-rejects-for-non-elector", "max-conflict-ignores-newer-epoch", "persist-insufficient-epochs-final");
        group(Group.CONTROL, "control-epochs", "privileged-epochs-fixed");
        for (String name : new String[] { "control-epochs", "privileged-epochs-fixed", "recover-rejects-for-non-elector", "max-conflict-ignores-newer-epoch",
                                          "max-conflict-epoch-major-merge", "persist-insufficient-epochs-final", "invalidate-requires-promises" })
            // the epoch mechanisms of checkpoint 17 (see plans/archive/PLAN-checkpoints-1-17.md, item 9): orders of the change's steps, ready, learn and
            // max conflict shapes, second changes, and recovery shaping relative to another plan's coordinator
            config(name).options = "-epoch-changes 0.5 -epoch-orders 0.5 -epoch-quorums 0.5 -epoch-learns 0.5 -second-epoch 0.5"
                                   + " -max-conflict-shapes 0.5 -recovery-coordinators 0.3";
        // multi shard faults
        config("control-privileged").options = "-full-random-setup true";
        config("not-accept-precommitted").options = "-keys 2";
        config("privileged-multi-key").options = "-keys 2";
        config("privileged-multi-key-fixed").options = "-keys 2";
        config("h2-11").options = "-keys 2";
    }

    /**
     * the keys-2 bench set (Track A R67, the coordinator's decision after queue 74; selectable as {@code @keys2}, run with
     * {@code ParallelBench -workload keys2}, i.e. {@link ScenarioOptions#BENCH_KEYS2_OPTIONS}): the faults that need or
     * are found at two keys, with the replica-execution-detects pair (its -fixed config the set's control); the main
     * bench set runs at keys 1 ({@link ScenarioOptions#BENCH_KEYS})
     */
    static final List<String> KEYS2_SET = List.of("not-accept-precommitted", "privileged-multi-key", "discard-preaccept-deps",
                                                  "replica-execution-detects", "replica-execution-detects-fixed");

    /** the non-fast half of {@link Group#HELDOUT2} (8 configurations, selectable as {@code @heldout2-hard}) */
    static final Set<String> HELDOUT2_HARD = Set.of("h2-03", "h2-04", "h2-06", "h2-07", "h2-09", "h2-13", "h2-15", "h2-23");

    private static void group(Group group, String ... names)
    {
        for (String name : names)
            config(name).group = group;
    }

    /**
     * @param selector a comma separated list of configuration names, or of groups prefixed with {@code @} (also
     *                 {@code @keys2}, {@link #KEYS2_SET}, and {@code @heldout2-hard}), or of names
     *                 to exclude (from those selected so far) prefixed with {@code -} (e.g. {@code @tuned,-instability,control})
     * @return the names of the configurations selected
     */
    static List<String> select(String selector)
    {
        List<String> names = new ArrayList<>();
        for (String item : selector.split(","))
        {
            if (item.startsWith("-"))
            {
                names.remove(config(item.substring(1)).name);
            }
            else if (item.equalsIgnoreCase("@keys2"))
            {
                for (Config config : CONFIGS.values())
                    if (KEYS2_SET.contains(config.name) && !names.contains(config.name)) names.add(config.name);
            }
            else if (item.equalsIgnoreCase("@heldout2-hard") || item.equalsIgnoreCase("@heldout2_hard"))
            {
                for (Config config : CONFIGS.values())
                    if (HELDOUT2_HARD.contains(config.name) && !names.contains(config.name)) names.add(config.name);
            }
            else if (item.startsWith("@"))
            {
                Group group = Group.valueOf(item.substring(1).toUpperCase());
                for (Config config : CONFIGS.values())
                    if (config.group == group && !names.contains(config.name)) names.add(config.name);
            }
            else if (!names.contains(config(item).name))
            {
                names.add(item);
            }
        }
        return names;
    }

    static void add(String name, String description, Supplier<ProtocolConfig> protocol, Fault ... faults)
    {
        Set<Fault> set = EnumSet.noneOf(Fault.class);
        set.addAll(Arrays.asList(faults));
        CONFIGS.put(name, new Config(name, description, protocol, set));
    }

    static Config config(String name)
    {
        Config config = CONFIGS.get(name);
        if (config == null) throw new IllegalArgumentException("Unknown config: " + name + "; known: " + CONFIGS.keySet());
        return config;
    }

    enum Mode
    {
        /** the existing clocked burn test, with 1000 operations */
        clocked,
        /** the directed burn test, one run per seed */
        directed,
        /** the directed burn test, with a baseline run and some number of perturbed replays per seed */
        explore,
        /** the directed burn test, guided by the novelty of run features (see {@link GuidedSearch}) */
        guided,
        /** localised graph search around interesting and rarely-visited abstract states (see {@link GraphSearch}) */
        graph,
        /** for the schedule director, Go-Explore over protocol states: return to rarely visited states and explore from them (see {@link GoExplore}) */
        goexplore
    }

    static class Settings
    {
        ScenarioOptions scenario = new ScenarioOptions();
        double budgetSeconds = 60;
        long maxRuns = Long.MAX_VALUE;
        int replays = 30, maxFlips = 5;
        /** see {@link GuidedSearch#costAware} */
        boolean costAware;
        /**
         * whether a liveness failure (see {@link #isLivenessFailure}) is a detection, rather than inconclusive;
         * runs exceeding their CPU time remain inconclusive, as those in control configurations are harness stalls
         */
        boolean livenessDetects;
        /**
         * tokens whose features do not guide search (see {@link FeatureCounts#unrewarded}), e.g. {@code @unseen-sites};
         * empty by default
         */
        Set<String> unrewarded = Set.of();
        /** for {@link Mode#goexplore}: the resolution of cells (see {@link Cells#RESOLUTION}) and the chance of a fresh genome */
        int cellResolution = Cells.RESOLUTION;
        float freshChance = 0.1f;
    }

    static class Detection
    {
        final long runs;
        final double cpuSeconds;
        final String reproduce;
        final String kind;
        final String summary;

        Detection(long runs, double cpuSeconds, String reproduce, String kind, String summary)
        {
            this.runs = runs;
            this.cpuSeconds = cpuSeconds;
            this.reproduce = reproduce;
            this.kind = kind;
            this.summary = summary;
        }
    }

    static class Trial
    {
        final @Nullable Detection detection;
        /** the number of runs, and the CPU time they took (to the detection, if any) */
        final long runs;
        final double cpuSeconds;
        /** the number of runs that exceeded their budget, so were skipped */
        final int overBudget;
        /** the number of inconclusive runs of each kind (see {@link #limitKind}), and the reproducer of the first of each */
        final Map<String, Integer> limits;
        final Map<String, String> limitExamples;
        /** a description of the exploration achieved by the trial */
        final String stats;

        Trial(@Nullable Detection detection, long runs, double cpuSeconds, int overBudget, Map<String, Integer> limits, Map<String, String> limitExamples, String stats)
        {
            this.detection = detection;
            this.runs = runs;
            this.cpuSeconds = cpuSeconds;
            this.overBudget = overBudget;
            this.limits = limits;
            this.limitExamples = limitExamples;
            this.stats = stats;
        }
    }

    /**
     * Statistics accumulated over many directed runs
     */
    static class Totals
    {
        final OracleStats oracles = new OracleStats();
        /** the number of runs with each outcome (see {@link RunOutcome#signature}), for measuring the diversity of exploration */
        final Map<String, Long> signatures;
        /** the configuration and reproducer of each run that exceeded its budget (see {@link #isBudgetExceeded}) */
        final List<String> overBudget;

        /**
         * @param signatures accumulates the signatures of every run (and may be shared between totals)
         * @param overBudget accumulates the runs that exceed their budget (and may be shared between totals)
         */
        Totals(Map<String, Long> signatures, List<String> overBudget)
        {
            this.signatures = signatures;
            this.overBudget = overBudget;
        }

        void add(DirectedBurn.Result result)
        {
            oracles.add(result.stats);
            if (result.signature != null)
                signatures.merge(result.signature, 1L, Long::sum);
        }
    }

    /**
     * Run seeds from the given stream until a failure, or the budget is exhausted
     * @param totals accumulates the statistics of every directed run
     */
    static Trial trial(Config config, Mode mode, RandomSource seeds, Settings settings, Totals totals)
    {
        config.apply();
        double start = CpuTime.seconds();
        long runs = 0;
        int overBudget = 0;
        Map<String, Integer> limits = new TreeMap<>();
        Map<String, String> limitExamples = new TreeMap<>();
        // we track the features of every directed run, so that we may compare the novelty of each mode's exploration
        ScenarioOptions options = settings.scenario;
        FeatureCounts features = new FeatureCounts(settings.unrewarded);
        long guidedSeed = seeds.nextLong();
        Search search;
        switch (mode)
        {
            default: throw new AssertionError();
            case clocked: search = null; break;
            case directed: search = Search.random(seeds, options, features); break;
            case explore: search = Search.explore(seeds, options, settings.replays, settings.maxFlips, features); break;
            case guided:
            {
                GuidedSearch guided = guided(new DefaultRandom(guidedSeed), options, features, settings);
                search = guided;
                break;
            }
            case graph: search = new GraphSearch(new DefaultRandom(seeds.nextLong()), guided(new DefaultRandom(guidedSeed), options, features, settings)); break;
            case goexplore:
            {
                Cells.RESOLUTION = settings.cellResolution;
                Cells.UNREWARDED = settings.unrewarded;
                GoExplore goExplore = new GoExplore(new DefaultRandom(guidedSeed), options, features);
                goExplore.freshChance = settings.freshChance;
                search = goExplore;
                break;
            }
        }

        double nextProgress = settings.budgetSeconds / 4;
        List<String> progress = new ArrayList<>();
        Detection detection = null;
        while (runs < settings.maxRuns && CpuTime.seconds() - start < settings.budgetSeconds)
        {
            if (CpuTime.seconds() - start >= nextProgress)
            {
                progress.add(String.format("%.0fs:%d/%d", nextProgress, features.baseFeatures(), features.features()));
                nextProgress += settings.budgetSeconds / 4;
            }

            ++runs;
            long activationsBefore = activations(config.faults);
            long seed = search == null ? seeds.nextLong() : 0;
            Genome genome = search == null ? null : search.next();
            String reproduce = genome == null ? "BurnTest -s " + seed : DirectedBurn.commandLine(config.name, genome);
            // graph search guides on the abstract states of each run
            DirectedBurn.Result result = new DirectedBurn.Result(mode == Mode.graph);
            result.hashDecisions = false;
            result.recordCells = mode == Mode.goexplore || Boolean.getBoolean("accord.directed.recordCells");
            try
            {
                if (genome == null)
                {
                    BurnTestBase.run(seed, 1000);
                }
                else
                {
                    try { DirectedBurn.run(genome, result); }
                    finally { totals.add(result); }
                    search.record(genome, result);
                }
            }
            catch (Throwable t)
            {
                Throwable cause = t instanceof SimulationException && t.getCause() != null ? t.getCause() : t;
                if (isBudgetExceeded(cause) && !(settings.livenessDetects && isLivenessFailure(cause)))
                {
                    logger.warn("FaultBench: run {} exceeded its budget ({}); skipping", reproduce, cause.getMessage());
                    totals.overBudget.add(config.name + " " + reproduce);
                    ++overBudget;
                    limits.merge(limitKind(cause), 1, Integer::sum);
                    limitExamples.putIfAbsent(limitKind(cause), reproduce);
                    if (search != null) search.exceededBudget(genome);
                    continue;
                }
                double detectedAt = CpuTime.seconds() - start;
                String unattributed = genome == null ? null : unattributed(config, genome, activationsBefore);
                String summary = unattributed == null ? summarise(cause) : UNATTRIBUTED + unattributed + "] " + summarise(cause);
                if (unattributed != null)
                    logger.warn("FaultBench: detection {} is not attributable to {}'s faults: {}", reproduce, config.name, unattributed);
                detection = new Detection(runs, detectedAt, reproduce, classify(cause), summary);
                break;
            }
        }

        String stats = "; " + features.describe() + " (" + String.join(" ", progress) + ')'
                       + (search == null ? "" : search.describe());
        double cpuSeconds = detection == null ? CpuTime.seconds() - start : detection.cpuSeconds;
        return new Trial(detection, runs, cpuSeconds, overBudget, limits, limitExamples, stats);
    }

    /** the prefix of the summary of a detection that is not attributable to its configuration's faults */
    static final String UNATTRIBUTED = "[unattributed: ";

    /**
     * Check that a detection is due to the configuration's faults: that some fault was activated in the run, and that
     * the same genome passes with the same protocol configuration but no faults. (A control configuration such as
     * {@code control} is not a valid comparison in general, as the topology drawn depends on the protocol configuration,
     * e.g. its fast paths.) The configuration is applied again afterwards.
     *
     * @return null if the detection is attributable, else why not
     */
    static @Nullable String unattributed(Config config, Genome genome, long activationsBefore)
    {
        if (config.faults.isEmpty())
            return null; // a control configuration: any failure is a false positive or a new bug, reported as such
        long activated = activations(config.faults) - activationsBefore;
        String faultFree;
        Faults.unsafeSet(EnumSet.noneOf(Fault.class));
        try { faultFree = outcome(genome, new DirectedBurn.Result()); }
        catch (Throwable t) { faultFree = "error " + t; }
        finally { config.apply(); }

        if (!faultFree.equals("passed")) return "also " + faultFree + " without its faults" + (activated == 0 ? ", which were not activated" : "");
        if (activated == 0) return "its faults were not activated, but it passes without them (nondeterminism?)";
        return null;
    }

    /** @return the total activations so far of the given faults */
    static long activations(Set<Fault> faults)
    {
        long total = 0;
        for (Fault fault : faults)
            total += Faults.activations[fault.ordinal()];
        return total;
    }

    private static GuidedSearch guided(RandomSource random, ScenarioOptions options, FeatureCounts features, Settings settings)
    {
        GuidedSearch search = new GuidedSearch(random, options, features);
        search.costAware = settings.costAware;
        return search;
    }

    /**
     * Run the genome, with whatever configuration has been applied
     * @param result populated with the outcome of the run, even if it fails
     * @return {@code "passed"}, {@code "limit"} if the run exceeded one of its limits (see {@link #isBudgetExceeded}),
     *         or else the kind of failure (see {@link #classify})
     */
    static String outcome(Genome genome, DirectedBurn.Result result)
    {
        try
        {
            DirectedBurn.run(genome, result);
            return "passed";
        }
        catch (SimulationException e)
        {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            return isBudgetExceeded(cause) ? "limit" : classify(cause);
        }
    }

    /**
     * @return true if the run exceeded one of its limits (see {@link SimulationLimitExceeded}), or did not receive a
     *         reply to every client request (reported by {@link BurnTestBase}), which we also treat as inconclusive
     */
    static boolean isBudgetExceeded(Throwable t)
    {
        for (Throwable cur = t ; cur != null ; cur = cur.getCause())
        {
            if (cur instanceof SimulationLimitExceeded) return true;
            if (isIncompleteResponses(cur)) return true;
        }
        return false;
    }

    /**
     * @return the kind of an inconclusive run (see {@link #isBudgetExceeded}): {@code incomplete} if the simulation
     *         became quiescent (no choices for the director, and no recurring work) with some client request unanswered;
     *         {@code idle} if it advanced the clock repeatedly with nothing for the director to do; {@code steps} or
     *         {@code advances} if it exceeded its number of decisions or clock advances; {@code cpu} if it exceeded its
     *         CPU time (see {@link ScenarioOptions#maxRunCpuSeconds})
     */
    static boolean isLivenessFailure(Throwable t)
    {
        switch (limitKind(t))
        {
            case "incomplete": case "idle": case "advances": case "steps": return true;
            default: return false;
        }
    }

    static String limitKind(Throwable t)
    {
        for (Throwable cur = t ; cur != null ; cur = cur.getCause())
        {
            if (isIncompleteResponses(cur)) return "incomplete";
            if (cur instanceof SimulationLimitExceeded)
            {
                String message = String.valueOf(cur.getMessage());
                if (message.contains("idle clock advances")) return "idle";
                if (message.contains("clock advances")) return "advances";
                if (message.contains(" steps")) return "steps";
                if (message.contains("cpu")) return "cpu";
                return "other";
            }
        }
        return "other";
    }

    private static boolean isIncompleteResponses(Throwable t)
    {
        return t.getMessage() != null && t.getMessage().startsWith("Incomplete set of responses");
    }

    static String classify(Throwable t)
    {
        for (Throwable cur = t ; cur != null ; cur = cur.getCause())
        {
            if (cur instanceof ReplicaAgreement.Disagreement) return "agreement";
            if (cur instanceof ChosenValues.Violation) return "chosen";
            if (cur instanceof RecoveryConformance.Violation) return "conformance";
            if (cur instanceof MaxConflictOracle.Violation) return "max-conflict";
            String name = cur.getClass().getName();
            if (name.contains("HistoryViolation") || name.contains("verify")) return "verifier";
            if (cur instanceof SimulationLimitExceeded || isIncompleteResponses(cur)) return "liveness";
        }
        for (StackTraceElement e : t.getStackTrace())
        {
            if (e.getClassName().startsWith("accord.verify")) return "verifier";
        }
        return "invariant";
    }

    static String summarise(Throwable t)
    {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root && !(root instanceof ReplicaAgreement.Disagreement) && !(root instanceof ChosenValues.Violation) && !(root instanceof RecoveryConformance.Violation))
            root = root.getCause();
        // MonitoredPendingQueue reports failures as suppressed exceptions of a generic assertion
        if ("Unexpected exception encountered".equals(root.getMessage()) && root.getSuppressed().length > 0)
            root = root.getSuppressed()[0];
        String message = root.getClass().getSimpleName() + ": " + root.getMessage();
        message = message.replace('\n', ' ');
        return message.length() > 300 ? message.substring(0, 300) + "..." : message;
    }

    /**
     * Run trials as instructed on stdin, one per line ({@link ParallelBench.Unit#toLine}), and report each
     * ({@link ParallelBench.Record}) on stdout, prefixed by {@code RESULT\t}, until stdin is closed. Each trial is
     * run as by {@link #main}, so has the same outcome; but the statistics of each trial are reported separately.
     */
    static void worker()
    {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)))
        {
            String line;
            while ((line = in.readLine()) != null)
            {
                if (line.isBlank()) continue;
                ParallelBench.Unit unit = ParallelBench.Unit.parse(line);
                Settings settings = new Settings();
                String[] args = unit.args.isBlank() ? new String[0] : unit.args.trim().split(" +");
                for (int i = 0 ; i < args.length ; i += 2)
                {
                    if (!settings.scenario.parse(args[i], args[i + 1]) && !parseSetting(settings, args[i], args[i + 1]))
                        throw new IllegalArgumentException("Invalid option: " + args[i]);
                }
                settings.scenario.resolve();

                Config config = config(unit.config);
                takeActivations();
                long[] branchesBefore = Coverage.BRANCHES.clone();
                Totals totals = new Totals(new HashMap<>(), new ArrayList<>());
                Trial trial = trial(config, Mode.valueOf(unit.mode), new DefaultRandom(trialSeed(unit.loopSeed, unit.trial)), settings, totals);
                StringBuilder branches = new StringBuilder();
                for (BranchEventListener.Branch branch : BranchEventListener.Branch.values())
                {
                    long count = Coverage.BRANCHES[branch.ordinal()] - branchesBefore[branch.ordinal()];
                    if (count > 0) branches.append(branches.length() == 0 ? "" : ",").append(branch).append('=').append(count);
                }
                Detection detection = trial.detection;
                ParallelBench.Record record = new ParallelBench.Record(unit, config.group.name(), settings.budgetSeconds,
                                                                       detection == null ? ParallelBench.Record.NOT_DETECTED : detection.kind,
                                                                       trial.cpuSeconds, trial.runs, trial.overBudget,
                                                                       takeActivations().trim().replace(' ', ','), branches.toString(),
                                                                       trial.stats.replaceFirst("^; ", ""),
                                                                       detection == null ? "" : detection.reproduce,
                                                                       detection == null ? "" : detection.summary,
                                                                       ParallelBench.Record.encode(trial.limits),
                                                                       String.join(" | ", trial.limitExamples.entrySet().stream().map(e -> e.getKey() + ": " + e.getValue()).toArray(String[]::new)));
                System.out.println("RESULT\t" + record.toLine());
                System.out.flush();
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        System.exit(0);
    }

    /**
     * @return the seed of the stream of seeds of the given trial (shared by {@link #main} and {@link #worker})
     */
    static long trialSeed(long loopSeed, int trial)
    {
        return loopSeed * 31 + trial;
    }

    /**
     * Parse a command line option of {@link Settings} (other than its scenario options)
     * @return true if the option was recognised
     */
    static boolean parseSetting(Settings settings, String option, String value)
    {
        switch (option)
        {
            default: return false;
            case "-budget-seconds": settings.budgetSeconds = Double.parseDouble(value); break;
            case "-max-runs": settings.maxRuns = Long.parseLong(value); break;
            case "-replays": settings.replays = Integer.parseInt(value); break;
            case "-flips-per-run": settings.maxFlips = Integer.parseInt(value); break;
            case "-cost-aware": settings.costAware = Boolean.parseBoolean(value); break;
            case "-liveness-detects": settings.livenessDetects = Boolean.parseBoolean(value); break;
            case "-unrewarded": settings.unrewarded = FeatureCounts.parseUnrewarded(value); break;
            case "-cells": settings.cellResolution = Integer.parseInt(value); break;
            case "-goexplore-fresh": settings.freshChance = Float.parseFloat(value); break;
        }
        return true;
    }

    public static void main(String[] args)
    {
        if (args.length > 0 && args[0].equals("-worker"))
        {
            worker();
            return;
        }

        List<String> configs = new ArrayList<>(CONFIGS.keySet());
        List<Mode> modes = new ArrayList<>(List.of(Mode.directed, Mode.explore));
        int trials = 3;
        long loopSeed = 1;
        Settings settings = new Settings();
        for (int i = 0 ; i < args.length ; i += 2)
        {
            if (settings.scenario.parse(args[i], args[i + 1]) || parseSetting(settings, args[i], args[i + 1]))
                continue;

            switch (args[i])
            {
                default: throw new IllegalArgumentException("Invalid option: " + args[i]);
                case "-configs": configs = select(args[i + 1]); break;
                case "-modes": modes = new ArrayList<>(); for (String m : args[i + 1].split(",")) modes.add(Mode.valueOf(m)); break;
                case "-trials": trials = Integer.parseInt(args[i + 1]); break;
                case "-loop-seed": loopSeed = Long.parseLong(args[i + 1]); break;
            }
        }
        settings.scenario.resolve();
        List<String> report = new ArrayList<>();
        report.add("Scenario: " + settings.scenario);
        Map<String, Long> signatures = new HashMap<>();
        List<String> overBudget = new ArrayList<>();

        for (String name : configs)
        {
            Config config = config(name);
            for (Mode mode : modes)
            {
                int detected = 0;
                List<Double> cpu = new ArrayList<>();
                Totals totals = new Totals(signatures, overBudget);
                for (int trial = 0 ; trial < trials ; ++trial)
                {
                    RandomSource seeds = new DefaultRandom(trialSeed(loopSeed, trial));
                    Trial result = trial(config, mode, seeds, settings, totals);
                    Detection detection = result.detection;
                    String line;
                    if (detection == null)
                    {
                        line = String.format("%-26s %-9s trial %d: not detected within %.0fs", name, mode, trial, settings.budgetSeconds);
                    }
                    else
                    {
                        ++detected;
                        cpu.add(detection.cpuSeconds);
                        line = String.format("%-26s %-9s trial %d: %-9s after %5d runs, %7.1fs cpu; reproduce: %s; %s", name, mode, trial, detection.kind, detection.runs, detection.cpuSeconds, detection.reproduce, detection.summary);
                    }
                    line += result.stats;
                    logger.info("FaultBench: {}", line);
                    report.add(line);
                }
                report.add(String.format("%-26s %-9s activations:%s %s", name, mode, takeActivations(), totals.oracles));
                cpu.sort(Double::compare);
                String line = String.format("%-26s %-9s SUMMARY: detected %d/%d%s", name, mode, detected, trials,
                                            cpu.isEmpty() ? "" : String.format(", median %.1fs cpu", cpu.get(cpu.size() / 2)));
                logger.info("FaultBench: {}", line);
                report.add(line);
            }
        }
        report.addAll(describeSignatures(signatures));
        report.add(Coverage.describeBranches());
        if (settings.scenario.conformance)
            report.add("Recovery conformance:\n" + RecoveryConformance.summary());
        if (!overBudget.isEmpty())
            report.add("Runs exceeding their budget (" + overBudget.size() + "): " + overBudget);
        Faults.unsafeSet(EnumSet.noneOf(Fault.class));
        report.add("Path counts: " + Coverage.PATHS);
        logger.info("FaultBench report:\n{}", String.join("\n", report));
        System.out.println(String.join("\n", report));
        System.exit(0);
    }

    /**
     * Describe (and reset) the counts of fault activations, e.g. {@code " TXN_INSTABILITY=12"}
     */
    static String takeActivations()
    {
        StringBuilder activations = new StringBuilder();
        for (Fault fault : Fault.values())
        {
            if (Faults.activations[fault.ordinal()] > 0)
                activations.append(' ').append(fault).append('=').append(Faults.activations[fault.ordinal()]);
            Faults.activations[fault.ordinal()] = 0;
        }
        return activations.toString();
    }

    /**
     * Describe the diversity of run outcomes (see {@link RunOutcome#signature}), optionally writing every signature
     * and its count to the file named by {@code -Daccord.directed.signatures}
     */
    private static List<String> describeSignatures(Map<String, Long> counts)
    {
        List<String> report = new ArrayList<>();
        List<Map.Entry<String, Long>> signatures = new ArrayList<>(counts.entrySet());
        signatures.sort(Map.Entry.<String, Long>comparingByValue().reversed());
        long total = 0, singletons = 0;
        for (Map.Entry<String, Long> e : signatures)
        {
            total += e.getValue();
            if (e.getValue() == 1) ++singletons;
        }
        report.add(String.format("Signatures: %d distinct over %d runs (%d seen once)", signatures.size(), total, singletons));
        String dumpTo = System.getProperty("accord.directed.signatures");
        if (dumpTo != null)
        {
            try (PrintWriter out = new PrintWriter(dumpTo))
            {
                for (Map.Entry<String, Long> e : signatures)
                    out.println(e.getValue() + "\t" + e.getKey());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        for (int i = 0 ; i < Math.min(15, signatures.size()) ; ++i)
            report.add(String.format("  %7d %s", signatures.get(i).getValue(), signatures.get(i).getKey()));
        return report;
    }
}
