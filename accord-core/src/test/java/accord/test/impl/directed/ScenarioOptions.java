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

import java.util.Arrays;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Options restricting the generation (see {@link Genome#random}) and running of directed burn test scenarios, for
 * narrowing the search. Shared by the command line tools ({@link DirectedBurn}, {@link FaultBench}), and carried by
 * each {@link Genome}, so must not be modified once genomes have been generated.
 */
public class ScenarioOptions
{
    /**
     * the schedule director's defaults, in one place: {@link accord.test.impl.directed.schedule.Schedule.Options}' field
     * values (R-simplify.md P7); the schedule options below mirror them as the command line's surface
     */
    static final accord.test.impl.directed.schedule.Schedule.Options SCHEDULE_DEFAULTS = new accord.test.impl.directed.schedule.Schedule.Options();
    static
    {
        // (the command-line mirrors below are compared with SCHEDULE_DEFAULTS, the legacy generation's; a generation
        //  that changed one of them would print and parse it wrongly)
        accord.test.impl.directed.schedule.Schedule.Options g = accord.test.impl.directed.schedule.Schedule.Options.defaults(accord.test.impl.directed.schedule.Schedule.GENERATION), d = SCHEDULE_DEFAULTS;
        if (g.faultChance != d.faultChance || g.localTimeoutChance != d.localTimeoutChance || g.metaChance != d.metaChance
            || g.crossRecoveryChance != d.crossRecoveryChance || g.crashEndsCoordination != d.crashEndsCoordination
            || g.unplannedChance != d.unplannedChance || g.progressLogChance != d.progressLogChance
            || !Arrays.equals(g.placeWeights, d.placeWeights) || !Arrays.equals(g.entryWeights, d.entryWeights)
            || g.invalidateHomeWeight != d.invalidateHomeWeight || !Arrays.equals(g.fetchChances, d.fetchChances)
            || g.crashNodeChance != d.crashNodeChance || g.perShardChance != d.perShardChance || g.sources != d.sources
            || g.voteChance != d.voteChance || g.electorateChance != d.electorateChance)
            throw new AssertionError("generation " + accord.test.impl.directed.schedule.Schedule.GENERATION + " changes a schedule option mirrored on the command line");
    }

    /**
     * if positive, the number of keys (with {@link #minKeys} positive and below it, the range's top: a genome's count is
     * drawn over minKeys..keys, uniformly or by {@link #keysWeights}, from a stream of its own; Track A generation 6:
     * 2-key workloads in the benchmarks' mix); otherwise random
     */
    public int keys = -1;
    /** if positive and below {@link #keys}, the bottom of the range of the number of keys ({@code -keys 1-2}); otherwise unused */
    public int minKeys = -1;
    /** if non-null (with a range of keys), the relative weights of the key counts minKeys..keys ({@code -keys-weights w/w/...}) */
    public @Nullable float[] keysWeights;
    /**
     * the most keys one transaction touches ({@code -txn-keys n}, Track A R67): a plan draws 1..min(txnKeys, keys) keys
     * uniformly; 2, the historical cap of {@code Genome.pickKeys}, is the default (and the meaning of its absence)
     */
    public int txnKeys = 2;

    /**
     * the benchmarks' workload (Track A generation 6), each part one line to switch: the transaction count ({@code -ops
     * 1-4}, queue 59's verdict, decided 2026-12-05; was {@code -ops 1-2}), the key count (keys 1 since R67, 2026-12-07; the
     * keys 1-2 mix of 12-05 to 12-07 was a net loss, queue 74), blind writes (MB's law {@code -blind-writes 0/0.2/0.5}, queue 62 read MB = M at keys 1, decided
     * 2026-12-05; {@code ""} = none)
     */
    public static final String BENCH_OPS = "-ops 1-4", BENCH_KEYS = "-keys 1", BENCH_BLIND_WRITES = "-blind-writes 0/0.2/0.5";
    /**
     * the keys-2 bench set's key count (Track A R67, queue 74: the 50/50 keys 1-2 mix cost the keys-1 faults ~0.64x per
     * CPU-h, keys 2 alone 0.16-0.18x on two of them, so the main set is keys 1 and multi-key behaviour is measured by a
     * separate set: {@code ParallelBench -workload keys2}, configurations {@code @keys2})
     */
    public static final String BENCH_KEYS2 = "-keys 2";
    static final String BENCH_TOPOLOGY = "-rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3";
    /** the benchmarks' shared options (ParallelBench, RarePanel, RelationCensus): the workload, then the topology */
    public static final String BENCH_OPTIONS = (BENCH_KEYS + ' ' + BENCH_OPS + ' ' + BENCH_BLIND_WRITES).trim().replaceAll(" +", " ")
                                               + ' ' + BENCH_TOPOLOGY;
    /** the keys-2 bench set's options: {@link #BENCH_OPTIONS} with {@link #BENCH_KEYS2} */
    public static final String BENCH_KEYS2_OPTIONS = (BENCH_KEYS2 + ' ' + BENCH_OPS + ' ' + BENCH_BLIND_WRITES).trim().replaceAll(" +", " ")
                                                     + ' ' + BENCH_TOPOLOGY;
    /** if positive, the range of the number of transactions; otherwise random */
    public int minOps = -1, maxOps = -1;
    /**
     * if non-null (with a range of transactions), the relative weights of the transaction counts minOps..maxOps (one
     * per count, text {@code -ops-weights w/w/...}; Track A R49: a workload biased towards the counts that give the most
     * per CPU-hour); otherwise the count is uniform over the range
     */
    public @Nullable float[] opsWeights;
    /**
     * if non-null, the law of a genome's share of blind writes (writes that read none of their keys: Track A R52; text
     * {@code -blind-writes v|lo/hi|lo/mode/hi}); each write is blind with that share; null: none
     */
    public @Nullable float[] blindWrites;
    /**
     * if non-null, the law of a genome's share of bank operations (Track R Part F, the invariant-preserving workload;
     * text {@code -bank v|lo/hi|lo/mode/hi}): each transaction is, with that share, a transfer (a write of 2 or more
     * accounts whose deltas sum to zero) or an audit (a read of every account), alongside the list workload's
     * transactions on the same keys (see {@link BankOracle}); null: none (the list workload alone, as before)
     */
    public @Nullable float[] bank;
    /** with {@link #bank}, the law of a genome's share of audits among its bank operations ({@code -bank-audits}) */
    public float[] bankAudits = { 0.2f, 0.35f, 0.5f };
    /** with {@link #bank}, the law of a genome's share of blind transfers (deltas appended at apply) among its transfers; the others read-modify-write ({@code -bank-blind}) */
    public float[] bankBlind = { 0f, 0.5f, 1f };
    /** with {@link #bank}, the most accounts one transfer writes ({@code -transfer-keys n}, n >= 2; drawn uniformly from 2..min(n, keys)) */
    public int transferKeys = 3;
    /**
     * with {@link #bank}, whether a genome ends with a final audit ({@code -bank-final-audit true}, Track R F.6 (1)): one
     * more transaction, an uncontrolled audit of every account, held back until every other transaction's client has
     * its outcome (see {@link DirectedSimulation#heldBack}), so that it audits every applied transfer; off by default
     */
    public boolean bankFinalAudit;
    /**
     * if non-null, the law of a genome's chance that each data-store operation of its transactions is delayed outside
     * the command store's queue ({@link TimedDataStore}, Track BC proposal 20; text {@code -data-latency v|lo/hi|lo/mode/hi});
     * null: none (every operation a task on the store's queue, as before)
     */
    public @Nullable float[] dataLatency;
    /** with {@link #dataLatency}, the law of a genome's maximum delay in milliseconds (text {@code -data-latency-ms}); null: 100 */
    public @Nullable float[] dataLatencyMillis;
    /** if non-null, the replication factors to pick between (repeats weight the choice) */
    public @Nullable int[] rfs;
    /** the probability per shard that its fast path electorate is shrunk to a random subset of its replicas */
    public float electorateChance;
    /** the probability that a plan chooses the PreAccept votes of some replicas (see {@link Plan.Vote}) */
    public float voteChance;
    /**
     * the probability that a plan's dissenting votes are placed by role relative to the run (see
     * {@link Genome.VoteGenes#resolveByRole}) rather than from the front of the candidates; decided from the votes' own
     * seed, so that without it (0, the default) every draw is unchanged
     */
    public float voteRoleChance;
    /** the probability that a plan's phase is gated on another plan's progress (see {@link Plan.Gate}) */
    public float gateChance;
    /**
     * If true, at most one recovery is active at a time (across all transactions), except that a second may begin
     * while the active recovery awaits the decision of another transaction; and each stopped plan has one recoverer,
     * unless competing recoveries are enabled for the run (see {@link #competingRecoveryChance}).
     */
    public boolean singleRecovery = true;
    /**
     * the probability that a plan has a gate on another plan's recovery progress, or that holds its own recovery (see
     * {@link Plan.Gate}); 0 (the default) leaves genome generation and mutation exactly as before recovery gates
     */
    public float recoveryGateChance;
    /**
     * the probability that a run changes topology once (a new epoch, see {@link EpochChanges}); 0 (the default) leaves
     * genome generation and mutation exactly as before epoch changes
     */
    public float epochChangeChance;
    /**
     * the probability that an epoch change orders some of its steps relative to plans' progress (see
     * {@link EpochChanges.Order}); 0 (the default) leaves epoch changes exactly as before orders
     */
    public float epochOrderChance;
    /**
     * the probability that an epoch change shapes the quorums through which its new epoch becomes ready at nodes (see
     * {@link EpochChanges.ReadyShape}); 0 (the default) leaves epoch changes exactly as before ready shapes
     */
    public float epochQuorumChance;
    /**
     * the probability that an epoch change shapes which nodes learn the new epoch first (see
     * {@link EpochChanges.LearnShape}); 0 (the default) leaves epoch changes exactly as before learn shapes
     */
    public float epochLearnChance;
    /**
     * the probability that an epoch change is followed by a second (see {@link EpochChanges.Genes#second}), and that
     * orders may hold a step until the latest epoch is learned ({@link EpochChanges.Order#untilLatest}); 0 (the
     * default) leaves epoch changes exactly as before second changes
     */
    public float secondEpochChance;
    /**
     * the probability that a plan's recovery includes or avoids the conflicting plan's coordinator in its
     * BeginRecovery quorum (see {@link Plan.OtherCoordinator}); 0 (the default) leaves genomes exactly as before
     */
    public float recoveryCoordinatorChance;
    /**
     * the probability that an epoch change shapes the quorum a bootstrap's max conflict query reaches first (see
     * {@link EpochChanges.MaxConflictShape}); 0 (the default) leaves epoch changes exactly as before
     */
    public float maxConflictShapeChance;
    /** no options: e.g. for mutating genes that have none of the optional parts */
    static final ScenarioOptions NONE = new ScenarioOptions();
    /** the probability that a run permits competing recoveries */
    public float competingRecoveryChance = DEFAULT_COMPETING_RECOVERY_CHANCE;
    private static final float DEFAULT_COMPETING_RECOVERY_CHANCE = 0.25f;
    /** the maximum CPU time for a single run (runs of a few transactions typically take around a millisecond) */
    public double maxRunCpuSeconds = DEFAULT_MAX_RUN_CPU_SECONDS;
    private static final double DEFAULT_MAX_RUN_CPU_SECONDS = 2;

    /** which director decides a run's events (see plans/archive/REFACTOR_PLAN.md) */
    public enum DirectorKind
    {
        /** the plan-centric, steered director ({@link Scenario}) */
        SCENARIO,
        /** the scheduler of macro events ({@link accord.test.impl.directed.schedule.ScheduleDirector}), which uses the genome's configuration only */
        SCHEDULE
    }
    public DirectorKind director = DirectorKind.SCENARIO;
    /** for the schedule director, the chance a run has node faults (see {@link accord.test.impl.directed.schedule.Schedule.FaultGenes}) */
    public float scheduleFaultChance = SCHEDULE_DEFAULTS.faultChance;
    /** for the schedule director, the chance a coordinator's LocalExecute times out as soon as registered */
    public float scheduleLocalTimeoutChance = SCHEDULE_DEFAULTS.localTimeoutChance;

    /**
     * whether runs report, as features for guided search, the order in which rounds of different flows reached each
     * replica, and the local state of each transaction at a replica when a round reached it (see {@link ArrivalFeatures})
     */
    public boolean arrivalFeatures;

    /** whether runs check recovery's local conformance to the protocol's rules (see {@link RecoveryConformance}) */
    public boolean conformance;
    /** with {@link #conformance}, whether runs report the proof cases they reach as features (CASE:<name>, for guided search; plans/tracks/C-coverage.md) */
    public boolean caseFeatures;
    /**
     * "hard" oracles (the user, 2026-11-29): turn off the oracle features motivated by specific known faults (tagged
     * {@link RecoveryConformance.Provenance#FAULT}: RR8, RA2; ReplicaAgreement's REJECTED executeAt check; MaxConflictOracle),
     * so that benchmarks can confirm which faults are found without tuned oracle assistance (plans/tracks/B-rules.md)
     */
    public boolean hardOracles;
    /**
     * with {@link #conformance}, also check NP5's rule (a Commit at t0 must not carry as a dep one its Accept did not
     * propose) for privileged transactions without the medium path, as rule NP6 (the 0x5F4016C6 finding, B-rules.md);
     * off by default until measured on the controls. Values (Request 26): {@code false} (off), {@code with-deps}
     * (PrivilegedCoordinatorWithDeps transactions only: the finding's combination), {@code without-deps}
     * (PrivilegedCoordinatorWithoutDeps only), {@code true} (both, the option's first meaning)
     */
    public DepsPlusScope depsPlusNoMediumPath = DepsPlusScope.OFF;
    /**
     * the random protocol setup's full range ({@link accord.burn.BurnTestBase#FULL_RANDOM_SETUP}: both privileged fast
     * paths together, every medium path permitted); off by default (Track A R73); FaultBench's control-privileged sets it
     */
    public boolean fullRandomSetup;

    /** the transactions NP6 checks (see {@link #depsPlusNoMediumPath}) */
    public enum DepsPlusScope
    {
        OFF("false"), WITH_DEPS("with-deps"), WITHOUT_DEPS("without-deps"), PRIVILEGED("true");

        public final String arg;
        DepsPlusScope(String arg) { this.arg = arg; }

        public boolean covers(accord.primitives.TxnId.FastPath fastPath)
        {
            switch (this)
            {
                default: throw new IllegalStateException(name());
                case OFF: return false;
                case WITH_DEPS: return fastPath == accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithDeps;
                case WITHOUT_DEPS: return fastPath == accord.primitives.TxnId.FastPath.PrivilegedCoordinatorWithoutDeps;
                case PRIVILEGED: return fastPath != accord.primitives.TxnId.FastPath.Unoptimised;
            }
        }

        static DepsPlusScope parse(String value)
        {
            for (DepsPlusScope scope : values())
                if (scope.arg.equals(value)) return scope;
            throw new IllegalArgumentException("-deps-plus-no-medium-path takes false, with-deps, without-deps or true: " + value);
        }
    }

    /** for the schedule director, the chance a run draws the parameters of its schedule (see {@link accord.test.impl.directed.schedule.Meta}) */
    public float scheduleMetaChance = SCHEDULE_DEFAULTS.metaChance;
    /** for the schedule director, the chance a run has interleaved recoveries (see {@link accord.test.impl.directed.schedule.Schedule.Options#crossRecoveryChance}) */
    public float scheduleCrossRecoveryChance = SCHEDULE_DEFAULTS.crossRecoveryChance;
    /**
     * for the schedule director, whether a crashed coordinator's coordination ends at its node (see
     * {@link accord.test.impl.directed.schedule.Schedule#crashEndsCoordination})
     */
    public boolean scheduleCrashEndsCoordination = SCHEDULE_DEFAULTS.crashEndsCoordination;
    /**
     * for the schedule director, the chance a run gives unplanned flows genes as they appear (see
     * {@link accord.test.impl.directed.schedule.Schedule#unplannedSeed})
     */
    public float scheduleUnplannedChance = SCHEDULE_DEFAULTS.unplannedChance;
    /** for the schedule director, the chance a run schedules progress log runs (see {@link accord.test.impl.directed.schedule.Schedule#progressLogSeed}) */
    public float scheduleProgressLogChance = SCHEDULE_DEFAULTS.progressLogChance;
    /**
     * the schedule director's placement, entry-point, Invalidate-scope and fetch-phase parameters (see
     * {@link accord.test.impl.directed.schedule.Schedule.Options}, where each is documented with its default); printed
     * only when not the defaults
     */
    public float[] schedulePlaceWeights = SCHEDULE_DEFAULTS.placeWeights.clone();
    public float[] scheduleEntryWeights = SCHEDULE_DEFAULTS.entryWeights.clone();
    public float scheduleInvalidateHomeWeight = SCHEDULE_DEFAULTS.invalidateHomeWeight;
    public float[] scheduleFetchChances = SCHEDULE_DEFAULTS.fetchChances.clone();
    /**
     * the schedule director's other parameters, set by name ({@code name=value,...}, arrays separated by {@code /}: see
     * {@link accord.test.impl.directed.schedule.Schedule.Options#set}), applied after the options above; null for none,
     * printed when given
     */
    public String scheduleParams;
    /**
     * the schedule director's generation of defaults ({@code -schedule-defaults}, always printed for the schedule
     * director): {@link accord.test.impl.directed.schedule.Schedule#GENERATION}, or the legacy generation 5 (its
     * reproducers replay)
     */
    public int scheduleGeneration = accord.test.impl.directed.schedule.Schedule.GENERATION;
    /*
     * Track R's review round (plans/tracks/A-control.md, "R-review round"): each defaults to the behaviour judged
     * closer to the protocol or more consistent
     */
    /** the chance a crash also takes its node down (see {@link accord.test.impl.directed.schedule.Schedule.Options#crashNodeChance}) */
    public float scheduleCrashNodeChance = SCHEDULE_DEFAULTS.crashNodeChance;
    /**
     * small: what a crash models is the coordinator giving up its coordination (its node keeps its state and answers);
     * a node that goes down is mostly explored by isolation faults already, and a crash taking the node down too
     * removes a replica from the same shards the transaction's quorums need (plans/tracks/A-control.md, Decisions)
     */
    /** the chance a slot has per-shard cuts and fates (see {@link accord.test.impl.directed.schedule.Schedule.Options#perShardChance}) */
    public float schedulePerShardChance = SCHEDULE_DEFAULTS.perShardChance;
    /**
     * half: shards' replicas see network conditions of their own (independent cuts), but much of what shapes a cut is
     * the coordinator's side, common to its shards (one cut), so neither extreme is the plausible default
     */
    /** who chooses the sources of reads, fetches and recovery awaits (see {@link accord.test.impl.directed.schedule.Schedule.SourceChoice}; legacy implementation) */
    public accord.test.impl.directed.schedule.Schedule.SourceChoice scheduleSources = SCHEDULE_DEFAULTS.sources;
    /** for meta-randomised runs, the selection models to pick from (comma separated names of {@link accord.test.impl.directed.schedule.Meta.SelectionModel}), or null for all */
    public String scheduleMetaModels;
    /** for meta-randomised runs, the features left as the other options have them (comma separated names of {@link accord.test.impl.directed.schedule.Meta.Feature}), or null for none */
    public String scheduleMetaExclude;

    /** the replication factors to use by default for narrow scenarios: odd, so that quorums and minorities partition the replicas */
    private static final int[] NARROW_RFS = { 5, 5, 5, 7 };

    /**
     * Parse a command line option, if it is one of ours
     * @return true if the option was recognised
     */
    public boolean parse(String option, String value)
    {
        switch (option)
        {
            default: return false;
            case "-keys":
            {
                String[] range = value.split("-");
                keys = Integer.parseInt(range[range.length - 1]);
                minKeys = range.length > 1 ? Integer.parseInt(range[0]) : -1;
                if (minKeys > keys || (range.length > 1 && minKeys <= 0)) throw new IllegalArgumentException("-keys n|min-max: " + value);
                if (minKeys == keys) minKeys = -1;
                break;
            }
            case "-txn-keys":
            {
                txnKeys = Integer.parseInt(value);
                if (txnKeys < 1) throw new IllegalArgumentException("-txn-keys n (n >= 1): " + value);
                break;
            }
            case "-keys-weights":
            {
                String[] split = value.split("/");
                keysWeights = new float[split.length];
                for (int i = 0 ; i < split.length ; ++i)
                    keysWeights[i] = Float.parseFloat(split[i]);
                break;
            }
            case "-ops":
            {
                String[] range = value.split("-");
                minOps = Integer.parseInt(range[0]);
                maxOps = Integer.parseInt(range[range.length - 1]);
                break;
            }
            case "-blind-writes":
            {
                String[] split = value.split("/");
                blindWrites = new float[split.length];
                for (int i = 0 ; i < split.length ; ++i)
                    blindWrites[i] = Float.parseFloat(split[i]);
                if (split.length > 3) throw new IllegalArgumentException("-blind-writes v|lo/hi|lo/mode/hi: " + value);
                break;
            }
            case "-bank":
                bank = parseLaw("-bank", value);
                break;
            case "-bank-audits":
                bankAudits = parseLaw("-bank-audits", value);
                break;
            case "-bank-blind":
                bankBlind = parseLaw("-bank-blind", value);
                break;
            case "-transfer-keys":
                transferKeys = Integer.parseInt(value);
                if (transferKeys < 2) throw new IllegalArgumentException("-transfer-keys n (n >= 2): " + value);
                break;
            case "-bank-final-audit":
                bankFinalAudit = Boolean.parseBoolean(value);
                break;
            case "-data-latency":
                dataLatency = parseLaw("-data-latency", value);
                break;
            case "-data-latency-ms":
                dataLatencyMillis = parseLaw("-data-latency-ms", value);
                break;
            case "-ops-weights":
            {
                String[] split = value.split("/");
                opsWeights = new float[split.length];
                for (int i = 0 ; i < split.length ; ++i)
                    opsWeights[i] = Float.parseFloat(split[i]);
                break;
            }
            case "-rf": rfs = Arrays.stream(value.split(",")).mapToInt(Integer::parseInt).toArray(); break;
            case "-electorates": electorateChance = Float.parseFloat(value); break;
            case "-votes": voteChance = Float.parseFloat(value); break;
            case "-vote-roles": voteRoleChance = Float.parseFloat(value); break;
            case "-gates": gateChance = Float.parseFloat(value); break;
            case "-recovery-gates": recoveryGateChance = Float.parseFloat(value); break;
            case "-epoch-changes": epochChangeChance = Float.parseFloat(value); break;
            case "-epoch-orders": epochOrderChance = Float.parseFloat(value); break;
            case "-epoch-quorums": epochQuorumChance = Float.parseFloat(value); break;
            case "-epoch-learns": epochLearnChance = Float.parseFloat(value); break;
            case "-second-epoch": secondEpochChance = Float.parseFloat(value); break;
            case "-recovery-coordinators": recoveryCoordinatorChance = Float.parseFloat(value); break;
            case "-max-conflict-shapes": maxConflictShapeChance = Float.parseFloat(value); break;
            case "-single-recovery":
                singleRecovery = Boolean.parseBoolean(value);
                competingRecoveryChance = singleRecovery ? 0f : 1f;
                break;
            case "-competing-recoveries":
                competingRecoveryChance = Float.parseFloat(value);
                singleRecovery = competingRecoveryChance == 0f;
                break;
            case "-max-run-seconds": maxRunCpuSeconds = Double.parseDouble(value); break;
            case "-director": director = DirectorKind.valueOf(value.toUpperCase()); break;
            case "-schedule-faults": scheduleFaultChance = Float.parseFloat(value); break;
            // (options of earlier generations: retired in Track A's re-baselining, R-simplify.md P1, P7, P8, section 4)
            case "-schedule-stances": case "-schedule-selectors": case "-schedule-relations": case "-schedule-order-models":
            case "-schedule-starts": case "-schedule-invalidate-scope": case "-schedule-start-at": case "-schedule-fetch-gate": case "-schedule-bind":
            case "-schedule-seeded-mutations": case "-schedule-tail-keyed": case "-schedule-start-gene": case "-schedule-electorate-cuts":
            case "-schedule-adhoc-options": case "-schedule-adhoc": case "-schedule-compositions": case "-schedule-config": case "-schedule-slow-key":
            case "-schedule-delivery": case "-schedule-levels-defaults": case "-schedule-antithetic":
            case "-schedule-probes": case "-schedule-late-replies": case "-schedule-cross-recovery-common": case "-schedule-slow": case "-schedule-scatter":
            case "-schedule-entry-unseen": case "-schedule-entry-neither": case "-schedule-maybe-recover": case "-schedule-direct-recover": case "-schedule-direct-invalidate":
                throw new IllegalArgumentException(option + ": " + accord.test.impl.directed.schedule.Schedule.RETIRED);
            case "-schedule-local-timeouts": scheduleLocalTimeoutChance = Float.parseFloat(value); break;
            case "-arrival-features": arrivalFeatures = Boolean.parseBoolean(value); break;
            case "-conformance": conformance = Boolean.parseBoolean(value); break;
            case "-case-features": caseFeatures = Boolean.parseBoolean(value); break;
            case "-hard-oracles": hardOracles = Boolean.parseBoolean(value); break;
            case "-deps-plus-no-medium-path": depsPlusNoMediumPath = DepsPlusScope.parse(value); break;
            case "-full-random-setup": fullRandomSetup = Boolean.parseBoolean(value); break;
            case "-schedule-meta": scheduleMetaChance = Float.parseFloat(value); break;
            case "-schedule-cross-recoveries": scheduleCrossRecoveryChance = Float.parseFloat(value); break;
            case "-schedule-progress-log": scheduleProgressLogChance = Float.parseFloat(value); break;
            case "-schedule-place-weights": schedulePlaceWeights = accord.test.impl.directed.schedule.Schedule.parseFloats(value); break;
            case "-schedule-entry-weights": scheduleEntryWeights = accord.test.impl.directed.schedule.Schedule.parseFloats(value); break;
            case "-schedule-invalidate-home-weight": scheduleInvalidateHomeWeight = Float.parseFloat(value); break;
            case "-schedule-fetch-chances": scheduleFetchChances = accord.test.impl.directed.schedule.Schedule.parseFloats(value); break;
            case "-schedule-unplanned": scheduleUnplannedChance = Float.parseFloat(value); break;
            case "-schedule-crash-ends-coordination": scheduleCrashEndsCoordination = Boolean.parseBoolean(value); break;
            case "-schedule-params": scheduleParams = value; scheduleOptions(); break;
            case "-schedule-defaults":
            {
                int generation = Integer.parseInt(value);
                if (generation != accord.test.impl.directed.schedule.Schedule.GENERATION && generation != accord.test.impl.directed.schedule.Schedule.LEGACY_GENERATION)
                    throw new IllegalArgumentException(option + " " + value + ": " + accord.test.impl.directed.schedule.Schedule.RETIRED);
                scheduleGeneration = generation;
                break;
            }
            case "-schedule-crash-node": scheduleCrashNodeChance = Float.parseFloat(value); break;
            case "-schedule-per-shard": schedulePerShardChance = Float.parseFloat(value); break;
            case "-schedule-sources": scheduleSources = accord.test.impl.directed.schedule.Schedule.SourceChoice.valueOf(value.toUpperCase()); break;
            case "-schedule-meta-models": scheduleMetaModels = value; scheduleOptions(); break;
            case "-schedule-meta-exclude": scheduleMetaExclude = value; scheduleOptions(); break;
        }
        return true;
    }

    /**
     * Apply defaults that depend on other options, once all have been parsed
     */
    /**
     * @return the probabilities with which the schedule director draws a schedule (see {@link accord.test.impl.directed.schedule.Schedule#random})
     */
    /**
     * a measurement hook ({@link FeatureCoverage}'s perturbations): applied last to every schedule option set drawn
     * here; null (the default) for none
     */
    static @Nullable java.util.function.Consumer<accord.test.impl.directed.schedule.Schedule.Options> scheduleOptionsHook;

    public accord.test.impl.directed.schedule.Schedule.Options scheduleOptions()
    {
        accord.test.impl.directed.schedule.Schedule.Options scheduleOptions = accord.test.impl.directed.schedule.Schedule.Options.defaults(scheduleGeneration);
        scheduleOptions.faultChance = scheduleFaultChance;
        scheduleOptions.localTimeoutChance = scheduleLocalTimeoutChance;
        scheduleOptions.metaChance = scheduleMetaChance;
        scheduleOptions.crossRecoveryChance = scheduleCrossRecoveryChance;
        scheduleOptions.crashEndsCoordination = scheduleCrashEndsCoordination;
        scheduleOptions.unplannedChance = scheduleUnplannedChance;
        scheduleOptions.progressLogChance = scheduleProgressLogChance;
        scheduleOptions.sources = scheduleSources;
        scheduleOptions.placeWeights = schedulePlaceWeights.clone();
        scheduleOptions.entryWeights = scheduleEntryWeights.clone();
        scheduleOptions.invalidateHomeWeight = scheduleInvalidateHomeWeight;
        scheduleOptions.fetchChances = scheduleFetchChances.clone();
        scheduleOptions.crashNodeChance = scheduleCrashNodeChance;
        scheduleOptions.voteChance = voteChance;
        scheduleOptions.electorateChance = electorateChance;
        scheduleOptions.perShardChance = schedulePerShardChance;
        // (parsed when given, so that a mistyped name fails at once)
        if (scheduleParams != null)
            scheduleOptions.set(scheduleParams);
        if (scheduleMetaModels != null)
            scheduleOptions.metaModels = Arrays.stream(scheduleMetaModels.split(",")).map(n -> accord.test.impl.directed.schedule.Meta.SelectionModel.valueOf(n.toUpperCase())).toArray(accord.test.impl.directed.schedule.Meta.SelectionModel[]::new);
        if (scheduleMetaExclude != null)
            for (String n : scheduleMetaExclude.split(","))
                scheduleOptions.metaExclude.add(accord.test.impl.directed.schedule.Meta.Feature.valueOf(n.toUpperCase().replace('-', '_')));
        if (scheduleOptionsHook != null)
            scheduleOptionsHook.accept(scheduleOptions);
        return scheduleOptions;
    }

    public ScenarioOptions resolve()
    {
        if (rfs == null && isNarrow())
            rfs = NARROW_RFS;
        return this;
    }

    /** a law {@code v|lo/hi|lo/mode/hi} (see {@link Genome#fromLaw}) */
    private static float[] parseLaw(String option, String value)
    {
        String[] split = value.split("/");
        if (split.length > 3) throw new IllegalArgumentException(option + " v|lo/hi|lo/mode/hi: " + value);
        float[] law = new float[split.length];
        for (int i = 0 ; i < split.length ; ++i)
            law[i] = Float.parseFloat(split[i]);
        return law;
    }

    private static String slashed(float[] values)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0 ; i < values.length ; ++i)
            sb.append(i == 0 ? "" : "/").append(values[i]);
        return sb.toString();
    }

    /**
     * the number of keys of a fresh genome: {@link #keys} if fixed; over a range, drawn from {@code random} (uniform
     * unless {@link #keysWeights})
     */
    int drawKeys(accord.utils.RandomSource random)
    {
        if (minKeys <= 0 || minKeys >= keys) return keys;
        if (keysWeights == null) return minKeys + random.nextInt(1 + keys - minKeys);
        if (keysWeights.length != 1 + keys - minKeys)
            throw new IllegalArgumentException("-keys-weights needs " + (1 + keys - minKeys) + " weights for -keys " + minKeys + '-' + keys);
        double total = 0;
        for (float w : keysWeights) total += w;
        double u = random.nextDouble() * total;
        for (int i = 0 ; i < keysWeights.length ; ++i)
        {
            u -= keysWeights[i];
            if (u < 0) return minKeys + i;
        }
        return keys;
    }

    /** the number of transactions of a fresh genome, drawn from {@code random} (uniform over the range unless {@link #opsWeights}) */
    int drawOperations(accord.utils.RandomSource random)
    {
        if (maxOps <= 0) return 4 + random.nextInt(12);
        if (opsWeights == null) return minOps + random.nextInt(1 + maxOps - minOps);
        if (opsWeights.length != 1 + maxOps - minOps)
            throw new IllegalArgumentException("-ops-weights needs " + (1 + maxOps - minOps) + " weights for -ops " + minOps + '-' + maxOps);
        double total = 0;
        for (float w : opsWeights) total += w;
        double u = random.nextDouble() * total;
        for (int i = 0 ; i < opsWeights.length ; ++i)
        {
            u -= opsWeights[i];
            if (u < 0) return minOps + i;
        }
        return maxOps;
    }

    private static String csv(float[] values)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0 ; i < values.length ; ++i) sb.append(i == 0 ? "" : ",").append(values[i]);
        return sb.toString();
    }

    /**
     * @return the arguments of a reproducer, checked: a schedule-director reproducer without {@code -schedule-defaults}
     *         was recorded under an earlier generation, retired in Track A's re-baselining (whose draws are gone), and is
     *         rejected (see {@link accord.test.impl.directed.schedule.Schedule#RETIRED})
     */
    public static String reproducerArgs(String args)
    {
        if ((args + ' ').contains("-director schedule ") && !(args + ' ').contains("-schedule-defaults "))
            throw new IllegalArgumentException("a schedule-director reproducer without -schedule-defaults: " + accord.test.impl.directed.schedule.Schedule.RETIRED);
        return args;
    }

    /**
     * @return the options parsed from {@code args} (e.g. as produced by {@link #toArgs}), resolved
     */
    public static ScenarioOptions fromArgs(String args)
    {
        ScenarioOptions options = new ScenarioOptions();
        String[] split = args.trim().isEmpty() ? new String[0] : args.trim().split(" +");
        if (split.length % 2 != 0)
            throw new IllegalArgumentException("Expected option value pairs: " + args);
        for (int i = 0 ; i < split.length ; i += 2)
        {
            if (!options.parse(split[i], split[i + 1]))
                throw new IllegalArgumentException("Invalid option " + split[i] + " in " + args);
        }
        return options.resolve();
    }

    /**
     * @return the command line options that reproduce these options (once resolved)
     */
    public String toArgs()
    {
        StringBuilder sb = new StringBuilder();
        if (keys > 0) sb.append(" -keys ").append(minKeys > 0 ? minKeys + "-" : "").append(keys);
        if (keysWeights != null) sb.append(" -keys-weights ").append(slashed(keysWeights));
        if (txnKeys != 2) sb.append(" -txn-keys ").append(txnKeys);
        if (maxOps > 0) sb.append(" -ops ").append(minOps).append('-').append(maxOps);
        if (opsWeights != null) sb.append(" -ops-weights ").append(slashed(opsWeights));
        if (blindWrites != null) sb.append(" -blind-writes ").append(slashed(blindWrites));
        if (bank != null) sb.append(" -bank ").append(slashed(bank)).append(" -bank-audits ").append(slashed(bankAudits)).append(" -bank-blind ").append(slashed(bankBlind)).append(" -transfer-keys ").append(transferKeys);
        if (bank != null && bankFinalAudit) sb.append(" -bank-final-audit true");
        if (dataLatency != null) sb.append(" -data-latency ").append(slashed(dataLatency));
        if (dataLatencyMillis != null) sb.append(" -data-latency-ms ").append(slashed(dataLatencyMillis));
        if (rfs != null) sb.append(" -rf ").append(Arrays.stream(rfs).mapToObj(Integer::toString).collect(Collectors.joining(",")));
        if (electorateChance > 0) sb.append(" -electorates ").append(electorateChance);
        if (voteChance > 0) sb.append(" -votes ").append(voteChance);
        if (voteRoleChance > 0) sb.append(" -vote-roles ").append(voteRoleChance);
        if (gateChance > 0) sb.append(" -gates ").append(gateChance);
        if (recoveryGateChance > 0) sb.append(" -recovery-gates ").append(recoveryGateChance);
        if (epochChangeChance > 0) sb.append(" -epoch-changes ").append(epochChangeChance);
        if (epochOrderChance > 0) sb.append(" -epoch-orders ").append(epochOrderChance);
        if (epochQuorumChance > 0) sb.append(" -epoch-quorums ").append(epochQuorumChance);
        if (epochLearnChance > 0) sb.append(" -epoch-learns ").append(epochLearnChance);
        if (secondEpochChance > 0) sb.append(" -second-epoch ").append(secondEpochChance);
        if (recoveryCoordinatorChance > 0) sb.append(" -recovery-coordinators ").append(recoveryCoordinatorChance);
        if (maxConflictShapeChance > 0) sb.append(" -max-conflict-shapes ").append(maxConflictShapeChance);
        if (!singleRecovery && competingRecoveryChance == 1f) sb.append(" -single-recovery false");
        else if (competingRecoveryChance != DEFAULT_COMPETING_RECOVERY_CHANCE) sb.append(" -competing-recoveries ").append(competingRecoveryChance);
        if (maxRunCpuSeconds != DEFAULT_MAX_RUN_CPU_SECONDS) sb.append(" -max-run-seconds ").append(maxRunCpuSeconds);
        if (director != DirectorKind.SCENARIO) sb.append(" -director ").append(director.name().toLowerCase());
        if (arrivalFeatures) sb.append(" -arrival-features true");
        if (conformance) sb.append(" -conformance true");
        if (caseFeatures) sb.append(" -case-features true");
        if (hardOracles) sb.append(" -hard-oracles true");
        if (depsPlusNoMediumPath != DepsPlusScope.OFF) sb.append(" -deps-plus-no-medium-path ").append(depsPlusNoMediumPath.arg);
        if (fullRandomSetup) sb.append(" -full-random-setup true");
        // (the schedule director's: its generation, then only what differs from its defaults, R-simplify.md P7)
        boolean schedule = director == DirectorKind.SCHEDULE;
        if (schedule) sb.append(" -schedule-defaults ").append(scheduleGeneration);
        if (schedule && scheduleFaultChance != SCHEDULE_DEFAULTS.faultChance) sb.append(" -schedule-faults ").append(scheduleFaultChance);
        if (schedule && scheduleLocalTimeoutChance != SCHEDULE_DEFAULTS.localTimeoutChance) sb.append(" -schedule-local-timeouts ").append(scheduleLocalTimeoutChance);
        if (scheduleMetaChance != SCHEDULE_DEFAULTS.metaChance) sb.append(" -schedule-meta ").append(scheduleMetaChance);
        if (schedule && scheduleCrossRecoveryChance != SCHEDULE_DEFAULTS.crossRecoveryChance) sb.append(" -schedule-cross-recoveries ").append(scheduleCrossRecoveryChance);
        if (schedule && scheduleCrashEndsCoordination != SCHEDULE_DEFAULTS.crashEndsCoordination) sb.append(" -schedule-crash-ends-coordination ").append(scheduleCrashEndsCoordination);
        if (schedule && scheduleUnplannedChance != SCHEDULE_DEFAULTS.unplannedChance) sb.append(" -schedule-unplanned ").append(scheduleUnplannedChance);
        if (scheduleProgressLogChance != SCHEDULE_DEFAULTS.progressLogChance) sb.append(" -schedule-progress-log ").append(scheduleProgressLogChance);
        if (!java.util.Arrays.equals(schedulePlaceWeights, SCHEDULE_DEFAULTS.placeWeights)) sb.append(" -schedule-place-weights ").append(csv(schedulePlaceWeights));
        if (!java.util.Arrays.equals(scheduleEntryWeights, SCHEDULE_DEFAULTS.entryWeights)) sb.append(" -schedule-entry-weights ").append(csv(scheduleEntryWeights));
        if (scheduleInvalidateHomeWeight != SCHEDULE_DEFAULTS.invalidateHomeWeight) sb.append(" -schedule-invalidate-home-weight ").append(scheduleInvalidateHomeWeight);
        if (!java.util.Arrays.equals(scheduleFetchChances, SCHEDULE_DEFAULTS.fetchChances)) sb.append(" -schedule-fetch-chances ").append(csv(scheduleFetchChances));
        if (schedule && scheduleCrashNodeChance != SCHEDULE_DEFAULTS.crashNodeChance) sb.append(" -schedule-crash-node ").append(scheduleCrashNodeChance);
        if (schedule && schedulePerShardChance != SCHEDULE_DEFAULTS.perShardChance) sb.append(" -schedule-per-shard ").append(schedulePerShardChance);
        if (scheduleSources != accord.test.impl.directed.schedule.Schedule.SourceChoice.IMPLEMENTATION) sb.append(" -schedule-sources ").append(scheduleSources.name().toLowerCase());
        if (scheduleParams != null) sb.append(" -schedule-params ").append(scheduleParams);
        if (scheduleMetaModels != null) sb.append(" -schedule-meta-models ").append(scheduleMetaModels);
        if (scheduleMetaExclude != null) sb.append(" -schedule-meta-exclude ").append(scheduleMetaExclude);
        return sb.length() == 0 ? "" : sb.substring(1);
    }

    boolean isNarrow()
    {
        return keys > 0 || maxOps > 0;
    }

    @Override
    public String toString()
    {
        return (keys > 0 ? "keys=" + (minKeys > 0 ? minKeys + "-" : "") + keys + (keysWeights != null ? ",keysWeights=" + slashed(keysWeights) : "") : "keys=random") + (txnKeys != 2 ? ",txnKeys=" + txnKeys : "") + ',' + (maxOps > 0 ? "ops=" + minOps + '-' + maxOps : "ops=random")
               + (opsWeights != null ? ",opsWeights=" + slashed(opsWeights) : "") + (blindWrites != null ? ",blindWrites=" + slashed(blindWrites) : "") + (bank != null ? ",bank=" + slashed(bank) + ",bankAudits=" + slashed(bankAudits) + ",bankBlind=" + slashed(bankBlind) + ",transferKeys=" + transferKeys + (bankFinalAudit ? ",bankFinalAudit" : "") : "") + (dataLatency != null ? ",dataLatency=" + slashed(dataLatency) : "") + (dataLatencyMillis != null ? ",dataLatencyMillis=" + slashed(dataLatencyMillis) : "") + (electorateChance > 0 ? ",electorateChance=" + electorateChance : "") + (rfs == null ? "" : ",rf=" + Arrays.toString(rfs))
               + ", voteChance=" + voteChance + ", gateChance=" + gateChance + (recoveryGateChance > 0 ? ", recoveryGateChance=" + recoveryGateChance : "") + (epochChangeChance > 0 ? ", epochChangeChance=" + epochChangeChance : "") + (epochOrderChance > 0 ? ", epochOrderChance=" + epochOrderChance : "") + (epochQuorumChance > 0 ? ", epochQuorumChance=" + epochQuorumChance : "") + (epochLearnChance > 0 ? ", epochLearnChance=" + epochLearnChance : "") + (secondEpochChance > 0 ? ", secondEpochChance=" + secondEpochChance : "") + (recoveryCoordinatorChance > 0 ? ", recoveryCoordinatorChance=" + recoveryCoordinatorChance : "") + (maxConflictShapeChance > 0 ? ", maxConflictShapeChance=" + maxConflictShapeChance : "") + (singleRecovery ? "" : ", competing recoveries");
    }
}
