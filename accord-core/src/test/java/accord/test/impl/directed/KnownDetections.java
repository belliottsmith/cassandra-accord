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

import java.util.EnumSet;
import java.util.List;

import accord.api.ProtocolModifiers.Faults;
import accord.api.ProtocolModifiers.Faults.Fault;

/**
 * Runs known to detect a fault (as found by {@link FaultBench}), each with the kind of failure it detects (see
 * {@link FaultBench#classify}). Used by {@link Fingerprint} (so that behaviour checks cover failing runs) and by
 * {@link KnownDetectionsTest} (so that we notice when a change to the harness means a reproducer no longer detects
 * its fault, and may re-record it).
 *
 * Reproducers depend on the exact behaviour of the harness, so they drift whenever its behaviour changes deliberately;
 * update this list (and record why) when they do. Entries use {@code -max-run-seconds 30} so that their outcome does
 * not depend on the speed of the machine.
 *
 * Usage: KnownDetections (prints a {@code KNOWN-DETECTION} line per entry, with its outcome)
 */
public final class KnownDetections
{
    static final String NARROW = "-keys 1 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 30";
    static final String NARROW_2_KEYS = "-keys 2 -ops 1-2 -rf 5,5,5,7 -electorates 0.7 -votes 0.5 -gates 0.3 -max-run-seconds 30";
    /** the schedule director at its defaults, generation 6 (Track A, re-recorded 2026-12-05) */
    static final String SCHEDULE = " -director schedule -schedule-defaults 6";
    /** the schedule director at generation 5 (Track A's re-baselining of 2026-11-27), for the lines pinned there */
    static final String SCHEDULE_5 = " -director schedule -schedule-defaults 5";

    static final class Detection
    {
        /** the name of the {@link FaultBench} configuration */
        final String config;
        /** the scenario options (see {@link ScenarioOptions#parse}) */
        final String options;
        final String lineage;
        /** the expected outcome (see {@link FaultBench#outcome}) */
        final String kind;

        Detection(String config, String options, String lineage, String kind)
        {
            this.config = config;
            this.options = options;
            this.lineage = lineage;
            this.kind = kind;
        }

        ScenarioOptions options()
        {
            return ScenarioOptions.fromArgs(options);
        }

        /**
         * @return the genome, with the configuration applied (which is global, see {@link FaultBench.Config#apply})
         */
        Genome apply()
        {
            FaultBench.config(config).apply();
            return Genome.parse(lineage, options());
        }

        /**
         * Run the detection in this JVM (applying its configuration globally)
         * @return the outcome of the run (see {@link FaultBench#outcome})
         */
        String run(DirectedBurn.Result result)
        {
            return FaultBench.outcome(apply(), result);
        }

        /**
         * Run the detection in this JVM with its configuration's protocol, but none of its faults, for attribution
         * (see {@link FaultBench#unattributed}): a detection must pass without its faults
         * @return the outcome of the run (see {@link FaultBench#outcome})
         */
        String runFaultFree(DirectedBurn.Result result)
        {
            Genome genome = apply();
            Faults.unsafeSet(EnumSet.noneOf(Fault.class));
            return FaultBench.outcome(genome, result);
        }

        @Override
        public String toString()
        {
            return "DirectedBurn -config " + config + ' ' + options + " -genome " + lineage;
        }
    }

    /** the Scenario director's detections (its frozen baseline) */
    static final List<Detection> SCENARIO = List.of(
        new Detection("instability", NARROW, "-240301433061951034", "agreement"),
        new Detection("discard-preaccept-deps", NARROW, "3099673192813498374", "agreement"),
        new Detection("committed-no-wait", NARROW, "3196242025950946533/m-4354923019123442411/m5838900275238173771/m1069012323468210583/m-6356227460483703484/m4340947755737866392/m-5936462124026118331/m7998010484524624835/m3233189769183378877", "agreement"),
        new Detection("recover-await-committed", NARROW, "3196242025950946533/m-4354923019123442411/m5838900275238173771/m1069012323468210583/m-6356227460483703484/m4340947755737866392/m-5936462124026118331/m7998010484524624835/m3233189769183378877", "invariant"),
        new Detection("stable-fast-ignore-promised", NARROW, "6050534992791617107", "agreement"),
        new Detection("privileged-commit-fail-stable", NARROW, "3152074175717155645", "invariant"),
        new Detection("not-accept-precommitted", NARROW_2_KEYS, "1279175708630863078", "invariant"),
        // found again in checkpoint 13 (FaultBench 3 x 120s, -loop-seed 51; see plans/archive/PLAN-checkpoints-1-17.md)
        new Detection("medium-path-quorum", NARROW, "1122623600387215240", "verifier"),
        new Detection("fast-quorum-medium-path", NARROW, "-5176943813107430545", "agreement"),
        new Detection("propose-no-mark-unstable", NARROW, "-7570732057150720385", "agreement"),
        new Detection("privileged-skip-earlier-wait", NARROW, "-4176340457999673060/m4059213620954529938", "agreement"),
        new Detection("recover-accept-skip-wait", NARROW, "-4985345044691118468", "agreement"),
        // rare: found in 1 of 5 trials of 300s (see plans/archive/PLAN-checkpoints-1-17.md, Open work)
        new Detection("privileged-coord-wp", NARROW, "4677786086210785950", "invariant"),
        // faults of local/fixes-121126 (FaultBench 3 x 30s, -loop-seed 51; see plans/archive/PLAN-checkpoints-1-17.md, checkpoint 14)
        new Detection("rejected-no-medium-path", NARROW, "8848926850143256364", "agreement"),
        // the first UNSEEN detection, by guided search with checkpoint 15's branch events and quorum features
        // (ParallelBench 6 x 120s, -loop-seed 51; see plans/archive/PLAN-checkpoints-1-17.md, checkpoint 15); the genome has no recovery gates, but
        // its lineage was drawn with them enabled
        new Detection("recover-coord-vote-wait-rf", NARROW + " -recovery-gates 0.3", "6397270284423428461/m223002745172853485/f110:-6283980943105019452/f3:-4828782683913196517/f56:8168655678275936095/m-4836882068909290552/m4744364540625413648/f6:-4848015482106032227/m-8131316555519858729/f103:1696522063184984665", "agreement")
    );

    /**
     * the schedule director's detections under generation 6 ({@link #SCHEDULE}), re-recorded by Track A (R65) from fresh
     * searches at track-A-gen6 b1cf8e4d (bench/A-g6-rerecord: ParallelBench on this NARROW workload, directed 2 x 300 s
     * per fault, then guided 2 x 300 s for the configs not detected), each replayed by Reproducers under the defaults
     * and passing without its fault (repro-all.txt); the first candidate per fault, except privileged-commit-fail-stable's
     * second (it keeps ChosenValues' "chosen" in the baseline). Pinned at generation 5 ({@link #SCHEDULE_5}):
     * fast-quorum-medium-path (not found at generation 6 in 2 x 300 s directed and guided, nor among 5,000 genomes near
     * its generation-5 reproducer; generation 5's from bench/F42-repro, queue 42, its only detection, replayed in
     * bench/A-known5b). Not found at either generation: recover-await-committed.
     *
     * The last two are not detections but ChosenValues regression checks (the privileged-multi-key false positive),
     * pinned at generation 5: with the oracle's former shards (one replica's route: bench/A-pmk/buggy-shards.diff, not
     * committed) restored, both report chosen (a transaction of two shards "decided on the fast path" by one shard's fast
     * votes, then invalidated; the second only with the fault on); with the current shards they pass (bench/A-known5/pmk)
     */
    static final List<Detection> SCHEDULE_DEFAULTS = List.of(
        new Detection("instability", NARROW + SCHEDULE, "732163170586909539", "invariant"),
        new Detection("discard-preaccept-deps", NARROW + SCHEDULE, "-365355925706173443", "agreement"),
        new Detection("stable-fast-ignore-promised", NARROW + SCHEDULE, "6009012205120136540", "invariant"),
        new Detection("privileged-commit-fail-stable", NARROW + SCHEDULE, "-4096472190813272486", "chosen"),
        new Detection("medium-path-quorum", NARROW + SCHEDULE, "-3485841722458696414", "agreement"),
        new Detection("privileged-skip-earlier-wait", NARROW + SCHEDULE, "5031658210138652144", "agreement"),
        new Detection("privileged-coord-wp", NARROW + SCHEDULE, "-7130561307319863799", "agreement"),
        new Detection("rejected-no-medium-path", NARROW + SCHEDULE, "-2495271138074119601", "agreement"),
        new Detection("committed-no-wait", NARROW + SCHEDULE, "732163170586909539", "agreement"),
        new Detection("recover-accept-skip-wait", NARROW + SCHEDULE, "5031658210138652144", "agreement"),
        new Detection("discard-preaccept-deps", NARROW_2_KEYS + SCHEDULE, "1064973671171624683", "agreement"),
        new Detection("fast-quorum-medium-path", NARROW + SCHEDULE_5, "-203043195450083169", "agreement"),
        // not detections: ChosenValues regression checks (see above)
        new Detection("privileged-multi-key-fixed", NARROW_2_KEYS + SCHEDULE_5, "4374494976813830604", "passed"),
        new Detection("privileged-multi-key", NARROW_2_KEYS + SCHEDULE_5, "3384904322962871855", "passed")
    );

    /**
     * RecoveryConformance's violations ({@code -conformance true}) on two of {@link #SCHEDULE_DEFAULTS}, so that the
     * conformance oracle's outcome is in a fingerprint (hashed in {@link Fingerprint}'s features line; see
     * {@link FeatureCoverage}): rules RD3_WAITS and RR8_OPTIMISED_WAIT
     */
    static final List<Detection> CONFORMANCE = List.of(
        new Detection("recover-accept-skip-wait", NARROW + SCHEDULE + " -conformance true", "5031658210138652144", "conformance"),
        new Detection("privileged-skip-earlier-wait", NARROW + SCHEDULE + " -conformance true", "5031658210138652144", "conformance")
    );

    /**
     * {@link #CONFORMANCE} with {@code -hard-oracles true} (fault-motivated oracle features off, see
     * {@link RecoveryConformance.Provenance}): RD3_WAITS (general) still detects; RR8_OPTIMISED_WAIT (written for
     * privileged-skip-earlier-wait) is off, and that run is then detected later by ReplicaAgreement; and
     * ReplicaAgreement's REJECTED check (written for rejected-no-medium-path) is off, and nothing else detects its run
     */
    static final List<Detection> HARD = List.of(
        new Detection("recover-accept-skip-wait", NARROW + SCHEDULE + " -conformance true -hard-oracles true", "5031658210138652144", "conformance"),
        new Detection("privileged-skip-earlier-wait", NARROW + SCHEDULE + " -conformance true -hard-oracles true", "5031658210138652144", "agreement"),
        new Detection("rejected-no-medium-path", NARROW + " -hard-oracles true", "8848926850143256364", "passed")
    );

    /** arm TJ's schedule parameters (Track F's queues 52-59: SEQUENCE late fates, TOTAL fates, idle JUMP) */
    static final String TJ_PARAMS = "late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,"
                                    + "neitherQuorum=true,seqHeadRank=true,placeAwayFromCoords=true,homeCoordChance=0.25,seqOlderFirst=0.75,"
                                    + "seqClock=TAIL,seqFate=TOTAL,idle=JUMP";

    /**
     * the schedule director's detections under pinned (non-default) schedule parameters: propose-no-mark-unstable's
     * only schedule-director detection (bench/F52-TJ-hard, arm TJ; replayed by Track BC, bench/BC-funnels/pnmu-F52.trace).
     * Also replica-execution-detects under the timed data store (Track BC, 2026-12-05; bench/BC-reattr/narrow.txt: 59 of
     * 300 such runs fail, all attributed): a replica's own read, delayed, sees a write at or above its own (its own,
     * applied meanwhile, or a later one), and the fault fast-applies despite the failed validateReply (Commands' activation).
     * Not in the known-schedule Fingerprint (a separate list, so that the generation-5 baseline stays as it is)
     */
    static final List<Detection> SCHEDULE_PINNED = List.of(
        new Detection("propose-no-mark-unstable", NARROW + SCHEDULE_5 + " -schedule-params " + TJ_PARAMS, "70231900926515766", "agreement"),
        new Detection("replica-execution-detects", NARROW + SCHEDULE_5 + " -data-latency 0.5/1", "1592590344", "invariant")
    );

    /** the detections {@link KnownDetectionsTest} checks */
    static final List<Detection> ALL = concat(SCENARIO, SCHEDULE_DEFAULTS, SCHEDULE_PINNED, CONFORMANCE, HARD);

    /**
     * the detections in {@link Fingerprint}'s baseline: the Scenario director's (its two legacy positions entries went
     * with the positions model, so its Fingerprint changed once then); {@link #SCHEDULE_DEFAULTS} are hashed separately
     */
    static final List<Detection> FINGERPRINT = SCENARIO;

    @SafeVarargs
    private static List<Detection> concat(List<Detection>... lists)
    {
        List<Detection> all = new java.util.ArrayList<>();
        for (List<Detection> list : lists)
            all.addAll(list);
        return java.util.Collections.unmodifiableList(all);
    }

    private KnownDetections() {}

    public static void main(String[] args)
    {
        // each line ends with the outcome, then the outcome without the configuration's faults (which must be "passed")
        for (Detection detection : ALL)
            System.out.println("KNOWN-DETECTION " + detection.config + ' ' + detection.lineage + ' ' + detection.run(new DirectedBurn.Result())
                               + ' ' + detection.runFaultFree(new DirectedBurn.Result()));
        System.exit(0);
    }
}
