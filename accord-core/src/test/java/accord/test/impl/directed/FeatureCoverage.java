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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import accord.test.impl.directed.schedule.Schedule;
import accord.utils.DefaultRandom;
import accord.utils.RandomSource;

/**
 * Which fingerprint line exercises each live feature (the user's request, 2026-11-26: before removals and a
 * simplification review, every feature must be in at least one fingerprint, so that a refactor cannot change it
 * silently).
 *
 * A feature is a field of {@link Schedule.Options} or of {@link ScenarioOptions} (those not mirrored into
 * {@link Schedule.Options}), and for an enum or boolean field each of its values. Each is claimed by an {@link Item}: a
 * corpus of runs (a prefix of an existing {@link Fingerprint} line, or a corpus of its {@code features} lines) whose
 * effective options have the feature active (a nonzero chance, a non-null array, the claimed value). A claim is checked
 * by perturbation: the item's runs are repeated with the field changed (halved, reversed, flipped, the next constant),
 * and at least one run's decisions, actions, features, states or outcome must differ, so that a change to what the
 * field does would change the fingerprint. What cannot be covered, or looks defunct, is listed with a reason
 * ({@link #UNCOVERED}, {@link #DEFUNCT}). {@link FeatureCoverageTest} fails when a field is neither claimed nor listed,
 * and when a claim does not hold.
 *
 * Usage: FeatureCoverage [-list] [-only id,...] [-triage which runs config] (prints UNACCOUNTED and PREFIX-MISMATCH
 * lines, then one line per claim: COVERED, INACTIVE, INSENSITIVE or ERROR; then the read check, {@link #GENERATOR}:
 * READ-CLAIM lines and READ-PROBLEM lines; run in a JVM of its own, as it applies {@link FaultBench} configurations)
 */
public class FeatureCoverage
{
    static final String SCHEDULE = " -director schedule";
    static final String SCHEDULE_NARROW = Fingerprint.NARROW + SCHEDULE;
    static final String SCHEDULE_NARROW_2_KEYS = Fingerprint.NARROW_2_KEYS + SCHEDULE;
    /**
     * the features corpora's base (Track A generation 6): the legacy generation 5, whose defaults the corpora's claims
     * were chosen against and which stays live (its reproducers replay) until the generation-6 retirements; the
     * prefixes of the existing lines (the schedule director at its defaults) claim generation 6's
     */
    static final String SCHEDULE_LEGACY = SCHEDULE + " -schedule-defaults " + accord.test.impl.directed.schedule.Schedule.LEGACY_GENERATION;
    static final String SCHEDULE_NARROW_LEGACY = Fingerprint.NARROW + SCHEDULE_LEGACY, SCHEDULE_NARROW_2_KEYS_LEGACY = Fingerprint.NARROW_2_KEYS + SCHEDULE_LEGACY;

    /** a corpus of runs and the features it claims */
    static final class Item
    {
        final String id;
        /** the existing fingerprint line whose prefix these runs are, or null for a corpus of the features lines */
        final @Nullable String line;
        final String config, options;
        final long seed;
        final int runs;
        /** {@code field}, {@code field=VALUE} (enum or boolean), {@code S.field} and {@code S.field=VALUE} for {@link ScenarioOptions} */
        final String[] claims;
        /** whether the runs are a search's (seeded by {@link #seed}) rather than random genomes: a guided search, or with {@link #randomSearch} the random search (which runs mirrors, see {@link Genome#isFollowedByMirror}) */
        boolean search, randomSearch;

        Item(String id, @Nullable String line, String config, String options, long seed, int runs, String... claims)
        {
            this.id = id;
            this.line = line;
            this.config = config;
            this.options = options;
            this.seed = seed;
            this.runs = runs;
            this.claims = claims;
        }

        Item search()
        {
            search = true;
            return this;
        }

        Item randomSearch()
        {
            search = randomSearch = true;
            return this;
        }

        /** a new search for these runs (as {@link Fingerprint} runs it) */
        Search newSearch(ScenarioOptions scenario)
        {
            return randomSearch ? Search.random(new DefaultRandom(seed), scenario, new FeatureCounts())
                                : new GuidedSearch(new DefaultRandom(seed), scenario, new FeatureCounts());
        }

        List<Genome> genomes(ScenarioOptions scenario)
        {
            RandomSource seeds = new DefaultRandom(seed);
            List<Genome> genomes = new ArrayList<>();
            for (int i = 0 ; i < runs ; ++i)
                genomes.add(Genome.random(seeds.nextLong(), scenario));
            return genomes;
        }
    }

    /** a prefix of the existing line {@code schedule:<config>} (the schedule director at its defaults, 1 key) */
    static Item schedule(String id, int runs, String... claims)
    {
        return new Item(id, "schedule:control", "control", SCHEDULE_NARROW, Fingerprint.SCHEDULE_SEED, runs, claims);
    }

    /** a prefix of the existing line {@code schedule-keys2:<config>} */
    static Item scheduleKeys2(String id, int runs, String... claims)
    {
        return new Item(id, "schedule-keys2:control", "control", SCHEDULE_NARROW_2_KEYS, Fingerprint.SCHEDULE_KEYS2_SEED, runs, claims);
    }

    /** a prefix of the existing line {@code narrow:<config>} (the Scenario director) */
    static Item narrow(String id, String config, int runs, String... claims)
    {
        return new Item(id, "narrow:" + config, config, Fingerprint.NARROW, Fingerprint.NARROW_SEED, runs, claims);
    }

    /** a prefix of the existing line {@code schedule-guided:instability} (guided search over schedules), or {@code -arrivals} */
    static Item scheduleGuided(String id, boolean arrivals, int runs, String... claims)
    {
        return new Item(id, "schedule-guided" + (arrivals ? "-arrivals" : "") + ":instability", "instability",
                        SCHEDULE_NARROW + (arrivals ? " -arrival-features true" : ""), arrivals ? Fingerprint.SCHEDULE_ARRIVALS_SEED : Fingerprint.SCHEDULE_GUIDED_SEED, runs, claims).search();
    }

    /** a corpus of the features lines: the Scenario director at 1 key with {@code extra} options */
    static Item featureScenario(String id, String extra, int runs, String... claims)
    {
        return new Item(id, null, "control", Fingerprint.NARROW + extra, id.hashCode(), runs, claims);
    }

    /** a corpus of the features lines: a guided search over schedules at 1 key with {@code extra} options */
    static Item featureSearch(String id, String extra, int runs, String... claims)
    {
        return new Item(id, null, "instability", SCHEDULE_NARROW_LEGACY + extra, id.hashCode(), runs, claims).search();
    }

    /** a prefix of the existing line {@code competing:<config>} (the Scenario director with competing recoveries) */
    static Item competing(String id, int runs, String... claims)
    {
        return new Item(id, "competing:control", "control", Fingerprint.COMPETING, Fingerprint.COMPETING_SEED, runs, claims);
    }

    /** a corpus of the features lines: the schedule director at 1 key with {@code extra} options */
    static Item feature(String id, String extra, int runs, String... claims)
    {
        return new Item(id, null, "control", SCHEDULE_NARROW_LEGACY + extra, id.hashCode(), runs, claims);
    }

    /** a corpus of the features lines: the schedule director at 2 keys with {@code extra} options */
    static Item feature2(String id, String extra, int runs, String... claims)
    {
        return new Item(id, null, "control", SCHEDULE_NARROW_2_KEYS_LEGACY + extra, id.hashCode(), runs, claims);
    }

    static final List<Item> ITEMS = List.of(
        // the schedule director at its defaults: what the existing lines exercise
        schedule("schedule-defaults", 40,
                 "S.scheduleGeneration", "late=SEQUENCE", "placeCoord=LOW", "crashModel=RUN", "idle=JUMP", "seqFate=TOTAL",
                 "seqHeadRank=true", "neitherQuorum=true", "neitherHeadChances", "restSupersededDrop",
                 "seqOlderFirst", "gapShares", "timeoutDelayWeights",
                 "secondRecoveryChance", "competingRecoveryChance", "waitingChance",
                 "fateWeights", "homeRuns=TAIL", "deadCrashAt=IMMEDIATE", "faultChance", "maxFaults", "healChance", "targetWeights",
                 "localTimeoutChance", "crossRecoveryChance",
                 "cutLevelWeights", "preAcceptCutWeights",
                 "preAcceptCutProfileWeights", "crashReplyWeights", "kindActivity",
                 "catchUpPreAccept", "catchUpAccept", "catchUpCommit", "catchUpAux", "placeBeforeChance",
                 "suspectChance", "recoveryAnchorWeights", "coordinatorAnchorWeights",
                 "anchorOtherChance", "cutHeadWeights", "suspectDeliverChance",
                 "replyImmediateChance", "replyLevelWeights", "sources=IMPLEMENTATION",
                 "unplannedChance", "placeWeights", "entryWeights",
                 "fetchChances", "fetchPhaseWeights", "faultAnchorWeights", "faultLateChance",
                 "coordinatorRoleWeights",
                 "voteChance", "voteCountWeights", "voteRoleWeights", "electorateChance",
                 "electorateGenes", "S.keys", "S.minOps", "S.maxOps", "S.rfs", "S.electorateChance", "S.voteChance",
                 "S.singleRecovery=true", "S.director=SCHEDULE", "S.arrivalFeatures=false"),
        // (R64, generation 6 with SHARED and the relation gene: seqClock=TAIL is left to seq-clock-tail (insensitive in these
        //  200 runs: under idle=JUMP a segment's slot rarely waits on the tail) and recoveryYHeadWeights to recovery-y-heads)
        // (R63: seqClock, placeAwayFromCoords, coordinatorAnchorProfileWeights, tailActionChance, crashNodeChance and
        //  voteMaxRejectChance moved here from schedule-defaults' 40 runs, insensitive there with generation 6's pending
        //  fate-mode or relation laws)
        schedule("schedule-defaults-line", 200,
                 "placeAwayFromCoords=true", "coordinatorAnchorProfileWeights", "tailActionChance", "crashNodeChance",
                 "voteMaxRejectChance", "suspectWeights", "coordinatorAnchorProfileChance", "faultRecoveryWeights",
                 "voteRejectDrawChance", "S.gateChance"),
        scheduleKeys2("schedule-keys2-defaults", 100, "anchorAllChance", "invalidateHomeWeight", "perShardChance"),
        scheduleGuided("schedule-guided", false, 150),
        scheduleGuided("schedule-guided-arrivals", true, 150, "S.arrivalFeatures=true", "electorateEdit=READ"),
        // the legacy generation 5's defaults (live until generation 6's retirements: its reproducers replay)
        feature("schedule-defaults-5", "", 40,
                 "coordinatorCrashChance", "firstRecoveryCrashChance", "late=ROUND", "placeCoord=LEGACY", "crashModel=LEGACY", "waiter=SHORT", "idle=TAIL", "placeAwayFromCoords=false", "levelsCatchUpOwn=false", "modeWeights", "insideLevelWeights", "supersededWeights", "replyCatchUpWeights", "otherAnchorWeights"),
        // (the generation-5 schedule-guided line's corpus: its seed, not a prefix of a line)
        new Item("schedule-guided-5", null, "instability", SCHEDULE_NARROW_LEGACY, Fingerprint.SCHEDULE_GUIDED_SEED, 150, "crashEndsCoordination=true", "electorateEdit=ANY").search(),
        feature("keys-range", " -keys 1-2 -keys-weights 1/3", 40, "S.minKeys", "S.keysWeights"),
        feature("txn-keys", " -keys 3 -txn-keys 3", 40, "S.txnKeys"),

        // the schedule director's off-by-default features under levels (the features line)
        feature("pair-timestamps", " -schedule-params pairTimestampChance=0.5", 100, "pairTimestampChance", "pairTimestampWeights"),
        feature("txnid-skew", " -schedule-params txnIdSkewWeights=0.25/0.25/0.25/0.25", 40, "txnIdSkewWeights"),
        feature("slow-levels", " -schedule-params gapShares=1/0/0/0,slowLevelWeights=0.5/0.2/0.2/0.1", 40, "slowLevelWeights"),
        feature2("slow-levels-keys2", " -schedule-params gapShares=1/0/0/0,slowLevelWeights=0.5/0.2/0.2/0.1", 40, "slowLevelWeights"),
        feature2("cut-head-y", " -schedule-params gapShares=0/1/0/0", 100, "cutHeadYCoordWeights"),
        feature("timeout-delays", " -schedule-params gapShares=0/0/0/1,timeoutDelayWeights=0.3/0.7", 40, "timeoutDelayWeights"),
        feature("reply-fates", " -schedule-params gapShares=0/0/1/0,replyFateWeights=0.7/0.3", 40, "replyFateWeights"),
        feature("late-sequence", " -schedule-params late=SEQUENCE", 40, "late=SEQUENCE", "lateLengthWeights", "lateHorizonPerFlow", "seqHeadRank=false", "seqClock=EVENTS", "seqFate=RULES"),
        feature("rest-superseded", " -schedule-params late=SEQUENCE,restSupersededDrop=0.6", 40, "restSupersededDrop"),
        feature("seq-head-rank", " -schedule-params late=SEQUENCE,seqHeadRank=true", 40, "seqHeadRank=true"),
        feature("seq-older-first", " -schedule-params late=SEQUENCE,seqOlderFirst=0.75", 40, "seqOlderFirst"),
        feature("neither-heads", " -schedule-params neitherHeadChances=0.2/0.5", 40, "neitherHeadChances", "neitherQuorum=false"),
        feature("dead-crash-quiescent", " -schedule-params deadCrashAt=QUIESCENT", 40, "deadCrashAt=QUIESCENT"),
        feature("waiter-callback", " -schedule-params waiter=CALLBACK", 40, "waiter=CALLBACK"),
        feature("rec-same-node", " -schedule-params recSameNodeChance=1,secondRecoveryChance=1", 100, "recSameNodeChance"),
        feature("anchor-other-coord", " -schedule-params anchorOtherCoordChance=0.5", 40, "anchorOtherCoordChance", "otherCoordAnchorWeights"),
        feature("crash-run-triangular", " -schedule-params crashModel=RUN,coordCrashMin=0.3,coordCrashMode=0.6,recCrashMax=0.9,recCrashMode=0.6,secondRecoveryChance=1", 100, "crashLaw=TRIANGULAR", "coordCrashMode", "coordCrashMin", "crossCrash=false", "recCrashSuccessorOnly=false", "recCrashMax", "recCrashMode"),
        feature("crash-run", " -schedule-params crashModel=RUN,crashLaw=DOUBLING,coordCrashMax=0.75,recCrashMin=0.3,recCrashPerDoubling=1,secondRecoveryChance=1", 100, "crashModel=RUN", "crashLaw=DOUBLING", "coordCrashMax", "recCrashMin", "recCrashPerDoubling", "recoveryCrashDecay", "crashChanceCap"),
        feature("ops-weights", " -ops 1-3 -ops-weights 1/2/1", 40, "S.opsWeights"),
        feature("crash-run-successor", " -schedule-params crashModel=RUN,crossCrash=true,recCrashSuccessorOnly=true,recCrashLow=0.5,recCrashMode=0.75,recCrashMax=1,secondRecoveryChance=1", 100, "crossCrash=true", "recCrashSuccessorOnly=true", "recCrashLow"),
        feature("run-laws", " -schedule-params crashModel=RUN,secondRecoveryChance=1,laws=coordinatorCrashChance:0.2/0.55/0.9+firstRecoveryCrashChance:0/0.015/0.27+handoffCrashChance:0.5/0.75/1+recCrashSuccessorOnly:0.5+crossCrash:0.5+recSameNodeChance:0/0.1/0.2", 100, "laws"),
        feature("crash-handoff", " -schedule-params crashModel=RUN,recCrashSuccessorOnly=true,handoffCrashChance=0.8,secondRecoveryChance=1", 100, "handoffCrashChance"),
        feature("fate-shared", " -schedule-params late=SEQUENCE,seqFate=TOTAL,fateSharedShare=1", 40, "fateSharedShare"),
        feature("fate-final", " -schedule-params late=SEQUENCE,seqFate=TOTAL,fateFinalShare=1", 40, "fateFinalShare"),
        feature("fate-split", " -schedule-params late=SEQUENCE,seqFate=TOTAL,fateSplitShare=1", 40, "fateSplitShare"),
        feature("hold", " -schedule-params holdChance=0.6,holdAllChance=0.5", 60, "holdChance", "holdAllChance", "holdKindWeights"),
        // (R74: the fetch release and invalidation holders)
        feature("hold-fetch-inv", " -schedule-params holdChance=1,holdAllChance=0.5,holdReleaseWeights=0.5/0.5,holdInvalidationChance=0.5", 100, "holdReleaseWeights", "holdInvalidationChance"),
        feature2("relation-gene-3", " -ops 3-4 -schedule-params relEarlyAboveBlindDecides=0.3,relEarlyCommittedBlind=0.25,relBridge=0.25,relPrivilegedBlind=0.2", 60,
                 "relEarlyAboveBlindDecides", "relEarlyCommittedBlind", "relBridge", "relPrivilegedBlind"),
        feature("relation-quiesce-oldest", " -ops 2-4 -schedule-params relLateBlindDecided=0.6,relQuiesceHolds=OLDEST", 60, "relQuiesceHolds=OLDEST"),
        feature("relation-quiesce-own-only", " -ops 2-4 -schedule-params relLateBlindDecided=0.6,relQuiesceHolds=OWN_ONLY", 60, "relQuiesceHolds=OWN_ONLY"),
        feature("relation-no-partner-crash", " -ops 2-4 -schedule-params relLateBlindDecided=0.6,relPartnerNoCrash=true", 60, "relPartnerNoCrash=true"),
        feature2("relation-gene", " -schedule-params relLateBlindDecided=0.3,relLateBlindAccepted=0.25,relEarlyAboveDep=0.25,relFocusChance=0.3,relContrast=0.5", 100,
                 "relLateBlindDecided", "relLateBlindAccepted", "relEarlyAboveDep", "relFocusChance", "relContrast", "relVersion", "relQuiesceHolds=OWN_FIRST", "relPartnerNoCrash=false"),
        feature("blind-writes", " -blind-writes 0.2/0.6", 40, "S.blindWrites"),
        // the bank workload (Track R Part F): at 4 accounts, so that -transfer-keys 3 vs 2 differs; the final audit on its own item
        feature("bank", " -keys 4 -bank 0.5/1", 40, "S.bank", "S.bankAudits", "S.bankBlind", "S.transferKeys", "S.bankFinalAudit=false"),
        feature("bank-final-audit", " -keys 3 -bank 0.5/1 -bank-final-audit true", 40, "S.bankFinalAudit=true"),
        feature("data-latency", " -data-latency 0.3/0.9 -data-latency-ms 5/200", 40, "S.dataLatency", "S.dataLatencyMillis"),
        feature("home-genes", " -schedule-params homeRuns=GENES,homeRunSpread=200,homeProtocolShare=0.5", 100, "homeRuns=GENES", "homeRunChance", "homeRunSpread", "homeProtocolShare"),
        feature("home-genes-max", " -schedule-params homeRuns=GENES,homeRunChance=1,homeRunMax=2,homeRunSpread=2", 100, "homeRunMax"),
        feature("seq-fate-total", " -schedule-params late=SEQUENCE,seqFate=TOTAL", 40, "seqFate=TOTAL"),
        feature("idle-jump", " -schedule-params late=SEQUENCE,seqFate=TOTAL,idle=JUMP", 40, "idle=JUMP"),
        feature("seq-clock-tail", " -schedule-params late=SEQUENCE,seqClock=TAIL", 40, "seqClock=TAIL"),
        feature("recovery-y-heads", " -ops 2-3 -schedule-params recoveryYHeadWeights=0.3/0", 60, "recoveryYHeadWeights"),
        feature("place-away", " -schedule-params placeAwayFromCoords=true", 100, "placeAwayFromCoords=true"),
        feature("home-coord", " -schedule-params homeCoordChance=0.5", 200, "homeCoordChance"),
        feature("neither-quorum", " -schedule-params neitherHeadChances=0.2/0.5,neitherQuorum=true", 40, "neitherQuorum=true"),
        feature("place-coord-low", " -schedule-params placeCoord=LOW", 100, "placeCoord=LOW", "recoveryCoordHeadWeight"),
        feature("gap-shares", " -schedule-params gapShares=0.5/0.5/0.5/0.5", 40, "gapShares"),
        feature("catch-up-own", " -schedule-params levelsCatchUpOwn=true", 40, "levelsCatchUpOwn=true"),
        feature("progress-log", " -schedule-progress-log 0.5", 40, "progressLogChance"),
        feature("sorter", " -schedule-sources sorter", 40, "sources=SORTER"),
        feature2("sorter-keys2", " -schedule-sources sorter", 100, "fetchSourceWeights", "readSourceWeights"),
        feature("fault-counts", " -schedule-params faultCountWeights=0.2/0.3/0.5", 40, "faultCountWeights"),
        feature2("anchors-unrelated", " -ops 2-4 -schedule-params anchorUnrelatedChance=0.5", 100, "anchorUnrelatedChance", "catchUpHeadWeights"),
        feature("meta", " -schedule-meta 0.5", 40, "metaChance", "metaModels", "metaExclude", "metaGroupChance",
                "meta:CRASH", "meta:RECOVERY_CRASH", "meta:FAULTS", "meta:HEAL", "meta:DROP_FATE", "meta:FAIL_FATE", "meta:LOCAL_TIMEOUTS", "meta:COMPETING_RECOVERY", "meta:SECOND_RECOVERY", "meta:WAITING", "meta:CROSS_RECOVERY"),
        feature("conformance", " -conformance true -case-features true", 40, "S.conformance=true", "S.caseFeatures=true"),
        competing("competing", 40, "S.singleRecovery=false"),

        // the Scenario director's options that no existing line sets
        featureScenario("scenario-epochs", " -epoch-changes 0.5 -epoch-orders 0.5 -epoch-quorums 0.5 -epoch-learns 0.5 -second-epoch 0.5"
                                           + " -max-conflict-shapes 0.5", 40,
                        "S.epochChangeChance", "S.epochOrderChance", "S.epochQuorumChance", "S.epochLearnChance", "S.secondEpochChance",
                        "S.maxConflictShapeChance"),
        featureScenario("scenario-shapes", " -recovery-coordinators 0.3 -recovery-gates 0.3 -vote-roles 0.5", 40,
                        "S.recoveryCoordinatorChance", "S.recoveryGateChance", "S.voteRoleChance"),
        narrow("scenario-defaults", "control", 40, "S.director=SCENARIO", "S.competingRecoveryChance")
    );

    /** features no fingerprint run can exercise, and why */
    static final Map<String, String> UNCOVERED = new LinkedHashMap<>();
    /**
     * features no engine reads since the positions model's removal, kept because the levels defaults draw them (the
     * random stream depends on their draws) or reproducers print them; removing them is a deliberate re-baselining
     */
    static final Map<String, String> INERT = new LinkedHashMap<>();
    /** features that look defunct (nothing reads them, or no setting of them is active), as candidates for removal */
    static final Map<String, String> DEFUNCT = new LinkedHashMap<>();
    /** the read check's listings (see {@link #readAll}): claims acting at generation on live genes, and claims acting only through the stream */
    static final Map<String, String> GENERATOR = new LinkedHashMap<>();
    /** see {@link #GENERATOR}: claims that hold only by shifting the generator's stream (the genes drawn with them are inert) */
    static final Map<String, String> STREAM_ONLY = new LinkedHashMap<>();
    static
    {
        GENERATOR.put("coordinatorCrashChance", "plans coordinator crashes (flow genes)");
        GENERATOR.put("secondRecoveryChance", "plans second recoveries");
        GENERATOR.put("competingRecoveryChance", "plans competing recoveries");
        GENERATOR.put("firstRecoveryCrashChance", "plans first recoveries' crashes");
        GENERATOR.put("waitingChance", "plans Waiting fetches");
        GENERATOR.put("faultChance", "plans node faults");
        GENERATOR.put("maxFaults", "bounds the number of node faults planned");
        GENERATOR.put("faultCountWeights", "weights the number of node faults planned");
        GENERATOR.put("healChance", "plans heals of node faults");
        GENERATOR.put("targetWeights", "draws node faults' targets");
        GENERATOR.put("faultLateChance", "draws node faults' late flag (read by RECIPIENT resolution)");
        GENERATOR.put("faultRecoveryWeights", "draws which recovery a fault targeting a recovery concerns");
        GENERATOR.put("localTimeoutChance", "plans coordinators' LocalExecute timeouts (live: fired at registration, R-simplify.md section 0)");
        GENERATOR.put("crossRecoveryChance", "plans interleaved recoveries");
        GENERATOR.put("replyImmediateChance", "draws whether the run's replies are immediate or levelled");
        GENERATOR.put("unplannedChance", "draws whether the run has unplanned flows (their seed)");
        GENERATOR.put("progressLogChance", "draws whether the run schedules progress-log runs (their seed)");
        GENERATOR.put("placeWeights", "draws recoveries' placement roles");
        GENERATOR.put("crashModel=LEGACY", "plans crashes at fixed chances (coordinators drawn again for interleaved recoveries)");
        GENERATOR.put("crashModel=RUN", "plans crashes at per-transaction chances drawn per run");
        GENERATOR.put("crashLaw=TRIANGULAR", "draws the run's crash chances by triangular laws");
        GENERATOR.put("crashLaw=DOUBLING", "draws the run's crash chances uniformly (coordinators) and per doubling (recoveries)");
        GENERATOR.put("coordCrashMode", "draws the run's coordinator crash chance (its mode)");
        GENERATOR.put("crossCrash=true", "crashes live coordinators of interleaved recoveries (LEGACY's second draw) under RUN");
        GENERATOR.put("crossCrash=false", "adds interleaved recoveries as competing recoveries under RUN");
        GENERATOR.put("recCrashSuccessorOnly=true", "crashes only recoveries followed by another planned one under RUN");
        GENERATOR.put("recCrashSuccessorOnly=false", "crashes any planned recovery under RUN");
        GENERATOR.put("laws", "draws the run's parameters by their per-parameter laws (Laws)");
        GENERATOR.put("handoffCrashChance", "draws handoff recoveries' crashes at their own chance under recCrashSuccessorOnly");
        GENERATOR.put("recCrashLow", "draws the run's first recoveries' crash chance (its lower bound)");
        GENERATOR.put("coordCrashMin", "draws the run's coordinator crash chance (its lower bound)");
        GENERATOR.put("recCrashMax", "draws the run's first recoveries' crash chance (its maximum)");
        GENERATOR.put("recCrashMode", "draws the run's first recoveries' crash chance (its mode)");
        GENERATOR.put("coordCrashMax", "draws the run's coordinator crash chance (uniform up to it)");
        GENERATOR.put("recCrashMin", "draws the run's first recoveries' crash chance (its lower bound)");
        GENERATOR.put("recCrashPerDoubling", "draws the run's first recoveries' crash chance (likelihood per doubling)");
        GENERATOR.put("recoveryCrashDecay", "draws the run's decay of successive recoveries' crash chances");
        GENERATOR.put("crashChanceCap", "caps the run's crash chances");
        GENERATOR.put("crashNodeChance", "draws whether a crash takes its node down");
        GENERATOR.put("sources=IMPLEMENTATION", "decides at generation whether the run draws sorter sources (their seed)");
        GENERATOR.put("sources=SORTER", "decides at generation whether the run draws sorter sources (their seed)");
        GENERATOR.put("coordinatorRoleWeights", "draws the configuration's coordinator roles (ScheduleConfig.draw)");
        GENERATOR.put("voteChance", "draws the configuration's injected votes");
        GENERATOR.put("voteRejectDrawChance", "draws the configuration's injected votes");
        GENERATOR.put("voteMaxRejectChance", "draws the configuration's injected votes");
        GENERATOR.put("electorateChance", "draws the configuration's fast-path electorates");
        GENERATOR.put("electorateGenes", "draws the configuration's fast-path electorates");
        GENERATOR.put("metaChance", "Meta draws the run's options at generation");
        GENERATOR.put("metaModels", "Meta draws the run's options at generation");
        GENERATOR.put("metaExclude", "Meta draws the run's options at generation");
        GENERATOR.put("metaGroupChance", "Meta draws the run's options at generation");
        UNCOVERED.put("S.maxRunCpuSeconds", "a per-run CPU budget: fingerprint runs end by their deterministic step limits (30s is never reached), and a run that hits it is machine-dependent");
        UNCOVERED.put("S.scheduleParams", "the text of -schedule-params, parsed into the fields it names (the items using it exercise the parser)");
        UNCOVERED.put("S.conformance=false", "the off value of an observer (RecoveryConformance): nothing to exercise; its on value is claimed");
        UNCOVERED.put("S.hardOracles=false", "the default (every oracle feature on): the value of every line; its alternative is the one to exercise");
        UNCOVERED.put("S.hardOracles=true", "turns off only fault-motivated oracle features (RecoveryConformance.Provenance), so changes only detections, which fingerprint corpora lack outside KnownDetections; KnownDetections.HARD replays it (KnownDetectionsTest)");
        UNCOVERED.put("S.depsPlusNoMediumPath=OFF", "the default (NP6 off until measured): the value of every line");
        for (String scope : new String[] { "WITH_DEPS", "WITHOUT_DEPS", "PRIVILEGED" })
            UNCOVERED.put("S.depsPlusNoMediumPath=" + scope, "adds only an oracle rule (NP6, conformance runs), so changes only detections, which fingerprint corpora do not exercise");
        UNCOVERED.put("S.fullRandomSetup=false", "the default (the random protocol setup's legacy range, Track A R73): the value of every line");
        UNCOVERED.put("S.fullRandomSetup=true", "a protocol-setup draw (fast and medium path sets per run), not a director feature; control-privileged's option, measured by its controls");
        UNCOVERED.put("S.caseFeatures=false", "the off value of an observer (proof-case features): nothing to exercise; its on value is claimed");
        UNCOVERED.put("awaitSourceWeights", "the sorter's AWAIT sources (SynchronousRecoverAwait with a choice of sources): insensitive in 100 keys-2 sorter runs, also with progress-log runs and with every recovery and crash chance 1 (150 runs)");
        UNCOVERED.put("electorateExcessWeights", "an electorate gene's excess (ScheduleConfig.electorate) is clamped to rf - 1: insensitive at the defaults (200 runs at 1 key, 100 at 2) and at -rf 7 -electorates 1 (100 runs)");
        UNCOVERED.put("crashEndsCoordination=false", "the legacy value; true acts rarely (no difference in 440 random runs, but in 9 of the 150 schedule-guided runs and a few features runs), so false is distinguishable only where true acts");
    }

    /** @return the {@link ScenarioOptions} fields that are not mirrored into {@link Schedule.Options} under the same name */
    static List<Field> scenarioFields()
    {
        List<Field> out = new ArrayList<>();
        for (Field f : ScenarioOptions.class.getFields())
        {
            if (Modifier.isStatic(f.getModifiers())) continue;
            String name = f.getName();
            if (name.startsWith("schedule") && name.length() > 8)
            {
                String mirror = Character.toLowerCase(name.charAt(8)) + name.substring(9);
                if (optionsField(mirror) != null) continue;
            }
            out.add(f);
        }
        return out;
    }

    static List<Field> optionsFields()
    {
        List<Field> out = new ArrayList<>();
        for (Field f : Schedule.Options.class.getDeclaredFields())
            if (!Modifier.isStatic(f.getModifiers()) && !f.isSynthetic()) out.add(f);
        return out;
    }

    static @Nullable Field optionsField(String name)
    {
        try { return Schedule.Options.class.getField(name); }
        catch (NoSuchFieldException e) { return null; }
    }

    static @Nullable Field scenarioField(String name)
    {
        try { return ScenarioOptions.class.getField(name); }
        catch (NoSuchFieldException e) { return null; }
    }

    /** @return the features that must be claimed or listed: every field, and each value of an enum or boolean field */
    static Set<String> targets()
    {
        Set<String> out = new TreeSet<>();
        for (Field f : optionsFields()) addTargets("", f, out);
        for (Field f : scenarioFields()) addTargets("S.", f, out);
        for (accord.test.impl.directed.schedule.Meta.Feature feature : accord.test.impl.directed.schedule.Meta.Feature.values())
            out.add("meta:" + feature.name());
        return out;
    }

    private static void addTargets(String prefix, Field f, Set<String> out)
    {
        String name = prefix + f.getName();
        out.add(name);
        Class<?> type = f.getType();
        if (type == boolean.class)
        {
            out.add(name + "=true");
            out.add(name + "=false");
        }
        else if (type.isEnum())
        {
            for (Object constant : type.getEnumConstants())
                out.add(name + '=' + ((Enum<?>) constant).name());
        }
    }

    /** @return the field a claim names, without its value */
    static String fieldOf(String claim)
    {
        int eq = claim.indexOf('=');
        return eq < 0 ? claim : claim.substring(0, eq);
    }

    /** @return the targets with no claim and no listing, and the claims and listings naming no target */
    static List<String> unaccounted()
    {
        Set<String> targets = targets();
        Set<String> accounted = new TreeSet<>();
        List<String> problems = new ArrayList<>();
        for (Item item : ITEMS)
        {
            for (String claim : item.claims)
            {
                if (!targets.contains(claim)) problems.add("stale claim " + item.id + ": " + claim);
                accounted.add(claim);
                accounted.add(fieldOf(claim));
            }
        }
        List<String> listings = concat(UNCOVERED.keySet(), DEFUNCT.keySet());
        listings.addAll(INERT.keySet());
        for (String listed : listings)
        {
            if (!targets.contains(listed)) problems.add("stale listing: " + listed);
            accounted.add(listed);
            accounted.add(fieldOf(listed));
        }
        for (String target : targets)
            if (!accounted.contains(target)) problems.add("unaccounted: " + target);
        return problems;
    }

    private static List<String> concat(Set<String> a, Set<String> b)
    {
        List<String> out = new ArrayList<>(a);
        out.addAll(b);
        return out;
    }

    /** a run's behaviour, as {@link Fingerprint} hashes it (without the reasons) */
    static String behaviour(Genome genome)
    {
        DirectedBurn.Result result = new DirectedBurn.Result(true);
        String outcome;
        try
        {
            outcome = FaultBench.outcome(genome, result);
        }
        catch (Throwable t)
        {
            outcome = "threw " + t.getClass().getSimpleName();
        }
        return String.format("%d %08x %016x %016x %s", result.decisions, result.actionHash,
                             Fingerprint.hashFeatures(result.features), Fingerprint.hashStates(result.stepStates), outcome);
    }

    static List<String> behaviours(Item item, ScenarioOptions scenario)
    {
        FaultBench.config(item.config).apply();
        List<String> out = new ArrayList<>();
        if (item.search)
        {
            // (as Fingerprint#search runs it)
            Search search = item.newSearch(scenario);
            for (int i = 0 ; i < item.runs ; ++i)
            {
                Genome genome;
                try { genome = search.next(); }
                catch (Throwable t) { out.add("next threw " + t.getClass().getSimpleName()); break; }
                DirectedBurn.Result result = new DirectedBurn.Result(true);
                String outcome = FaultBench.outcome(genome, result);
                if (outcome.equals("passed")) search.record(genome, result);
                else if (outcome.equals("limit")) search.exceededBudget(genome);
                out.add(String.format("%s %d %08x %016x %016x %s", genome.lineage, result.decisions, result.actionHash,
                                      Fingerprint.hashFeatures(result.features), Fingerprint.hashStates(result.stepStates), outcome));
            }
            return out;
        }
        for (Genome genome : item.genomes(scenario))
            out.add(behaviour(genome));
        return out;
    }

    /**
     * @return the claim's value in the given options if the feature is active there, else null with the reason in
     *         {@code inactive[0]}
     */
    static @Nullable Object activeValue(Object options, Field field, String claim, String[] inactive) throws IllegalAccessException
    {
        Object value = field.get(options);
        int eq = claim.indexOf('=');
        if (eq >= 0)
        {
            String expected = claim.substring(eq + 1);
            String actual = value instanceof Enum ? ((Enum<?>) value).name() : String.valueOf(value);
            if (!actual.equals(expected)) { inactive[0] = "is " + actual; return null; }
            return value;
        }
        if (value == null) { inactive[0] = "is null"; return null; }
        if (value instanceof Float && (Float) value == 0f) { inactive[0] = "is 0"; return null; }
        if (value instanceof Double && (Double) value == 0d) { inactive[0] = "is 0"; return null; }
        if (value instanceof Integer && (Integer) value == 0) { inactive[0] = "is 0"; return null; }
        return value;
    }

    /** @return a different value of the field's type (see the class comment) */
    static Object perturb(Field field, Object value)
    {
        Class<?> type = field.getType();
        if (type == float.class) return (Float) value / 2;
        if (type == double.class) return (Double) value / 2;
        if (type == int.class) return (Integer) value > 1 ? (Integer) value - 1 : (Integer) value + 1;
        if (type == boolean.class) return !(Boolean) value;
        if (type.isEnum())
        {
            Object[] constants = type.getEnumConstants();
            return constants[(((Enum<?>) value).ordinal() + 1) % constants.length];
        }
        if (type == float[].class)
        {
            float[] in = (float[]) value, out = new float[in.length];
            for (int i = 0 ; i < in.length ; ++i) out[i] = in[in.length - 1 - i];
            if (Arrays.equals(in, out)) out[0] = out[0] * 2 + 0.1f;
            return out;
        }
        if (type == int[].class)
        {
            int[] in = (int[]) value, out = new int[in.length];
            for (int i = 0 ; i < in.length ; ++i) out[i] = in[in.length - 1 - i];
            if (Arrays.equals(in, out)) out[0] = out[0] + 2;
            return out;
        }
        if (type.isArray())
        {
            Object[] in = (Object[]) value;
            return in.length > 1 ? Arrays.copyOf(in, in.length - 1) : in;
        }
        if (type == accord.test.impl.directed.schedule.Laws.class) return null; // (no laws: nothing drawn)
        if (Set.class.isAssignableFrom(type) && field.getName().equals("metaExclude"))
        {
            java.util.EnumSet<accord.test.impl.directed.schedule.Meta.Feature> out = java.util.EnumSet.allOf(accord.test.impl.directed.schedule.Meta.Feature.class);
            out.removeAll((Set<?>) value);
            return out;
        }
        throw new IllegalArgumentException("cannot perturb " + field.getName() + " of type " + type.getSimpleName());
    }

    /** @return the verdict on one claim of an item: COVERED, or INACTIVE, INSENSITIVE or ERROR with a reason */
    static String check(Item item, String claim, @Nullable List<String> baseline)
    {
        if (claim.startsWith("meta:"))
            return checkMeta(item, accord.test.impl.directed.schedule.Meta.Feature.valueOf(claim.substring(5)), baseline);
        boolean scenario = claim.startsWith("S.");
        String name = fieldOf(scenario ? claim.substring(2) : claim);
        try
        {
            ScenarioOptions base = ScenarioOptions.fromArgs(item.options);
            Field field = scenario ? scenarioField(name) : optionsField(name);
            if (field == null) return "ERROR no field " + name;
            String[] inactive = new String[1];
            Object value = activeValue(scenario ? base : base.scheduleOptions(), field, claim, inactive);
            if (value == null) return "INACTIVE " + inactive[0];
            Object perturbed = perturb(field, value);
            if (baseline == null) baseline = behaviours(item, base);
            List<String> changed;
            if (scenario)
            {
                ScenarioOptions options = ScenarioOptions.fromArgs(item.options);
                field.set(options, perturbed);
                changed = behaviours(item, options);
            }
            else
            {
                Consumer<Schedule.Options> hook = o -> {
                    try { field.set(o, perturbed); }
                    catch (IllegalAccessException e) { throw new IllegalStateException(e); }
                };
                ScenarioOptions.scheduleOptionsHook = hook;
                try { changed = behaviours(item, ScenarioOptions.fromArgs(item.options)); }
                finally { ScenarioOptions.scheduleOptionsHook = null; }
            }
            int differ = 0;
            for (int i = 0 ; i < Math.max(baseline.size(), changed.size()) ; ++i)
                if (i >= baseline.size() || i >= changed.size() || !Objects.equals(baseline.get(i), changed.get(i))) ++differ;
            return differ == 0 ? "INSENSITIVE (" + describe(value) + " -> " + describe(perturbed) + ", " + baseline.size() + " runs)"
                               : "COVERED " + differ + '/' + baseline.size();
        }
        catch (Throwable t)
        {
            return "ERROR " + t;
        }
    }

    /** a claim on one of {@link accord.test.impl.directed.schedule.Meta}'s draws: perturbed by excluding it */
    static String checkMeta(Item item, accord.test.impl.directed.schedule.Meta.Feature feature, @Nullable List<String> baseline)
    {
        try
        {
            ScenarioOptions base = ScenarioOptions.fromArgs(item.options);
            Schedule.Options options = base.scheduleOptions();
            if (options.metaChance == 0) return "INACTIVE metaChance is 0";
            if (options.metaExclude.contains(feature)) return "INACTIVE excluded";
            if (baseline == null) baseline = behaviours(item, base);
            ScenarioOptions.scheduleOptionsHook = o -> o.metaExclude.add(feature);
            List<String> changed;
            try { changed = behaviours(item, ScenarioOptions.fromArgs(item.options)); }
            finally { ScenarioOptions.scheduleOptionsHook = null; }
            int differ = 0;
            for (int i = 0 ; i < Math.max(baseline.size(), changed.size()) ; ++i)
                if (i >= baseline.size() || i >= changed.size() || !Objects.equals(baseline.get(i), changed.get(i))) ++differ;
            return differ == 0 ? "INSENSITIVE (excluded, " + baseline.size() + " runs)" : "COVERED " + differ + '/' + baseline.size();
        }
        catch (Throwable t)
        {
            return "ERROR " + t;
        }
    }

    static String describe(Object value)
    {
        if (value instanceof float[]) return Arrays.toString((float[]) value);
        if (value instanceof int[]) return Arrays.toString((int[]) value);
        if (value instanceof Object[]) return Arrays.toString((Object[]) value);
        return String.valueOf(value);
    }

    /*
     * The read check (R-simplify.md P3): a claim's perturbation may change runs only by shifting the generator's
     * stream (it draws with the field), whatever becomes of the genes so drawn. So each claim on a
     * {@link Schedule.Options} field in an item of random genomes is also checked with the schedules materialised
     * under the item's options (draws fixed) and the field perturbed only in the run's options: a difference means the
     * run reads it. A claimed field that no run reads must be listed in {@link #GENERATOR} (it decides at generation
     * what live genes are drawn, or is carried by the schedule's text) or {@link #STREAM_ONLY} (its claim holds only
     * through the stream: the genes it draws are inert); a listed field must not be read by a run.
     */
    // (GENERATOR and STREAM_ONLY are declared with the other listings, above)

    /** the item's genomes (drawn under its options, without {@link ScenarioOptions#scheduleOptionsHook}) with their schedules made explicit */
    static List<Genome> materialised(Item item)
    {
        FaultBench.config(item.config).apply();
        List<Genome> genomes = item.genomes(ScenarioOptions.fromArgs(item.options));
        for (Genome genome : genomes)
            genome.schedule = genome.schedule();
        return genomes;
    }

    /**
     * @return the items' materialised schedules whose text {@link Schedule#carry} changes with the options they were
     *         drawn with (it must not: else the read check perturbs more than the field)
     */
    static List<String> carryMismatches()
    {
        List<String> out = new ArrayList<>();
        for (Item item : ITEMS)
        {
            if (item.search) continue;
            for (Genome genome : materialised(item))
            {
                String before = genome.schedule.toText();
                Schedule.carry(genome.schedule, genome.schedule.options(genome.options.scheduleOptions()));
                if (!before.equals(genome.schedule.toText())) { out.add(item.id + ' ' + genome.lineage); break; }
            }
        }
        return out;
    }

    /** the behaviours of the item's materialised genomes, under the current {@link ScenarioOptions#scheduleOptionsHook} */
    static List<String> readBehaviours(List<Genome> genomes)
    {
        List<String> out = new ArrayList<>();
        for (Genome genome : genomes)
            out.add(behaviour(genome));
        return out;
    }

    /** @return the read verdict on one claim of an item of random genomes: READ, UNREAD or INACTIVE/ERROR with a reason */
    static String checkRead(Item item, String claim, List<String> baseline)
    {
        String name = fieldOf(claim);
        try
        {
            Field field = optionsField(name);
            if (field == null) return "ERROR no field " + name;
            String[] inactive = new String[1];
            Object value = activeValue(ScenarioOptions.fromArgs(item.options).scheduleOptions(), field, claim, inactive);
            if (value == null) return "INACTIVE " + inactive[0];
            Object perturbed = perturb(field, value);
            List<Genome> genomes = materialised(item);
            Consumer<Schedule.Options> hook = o -> {
                try { field.set(o, perturbed); }
                catch (IllegalAccessException e) { throw new IllegalStateException(e); }
            };
            // the parameters the schedules carry, and the run's options, perturbed; the draws fixed
            ScenarioOptions.scheduleOptionsHook = hook;
            List<String> changed;
            try
            {
                for (Genome genome : genomes)
                    Schedule.carry(genome.schedule, genome.schedule.options(genome.options.scheduleOptions()));
                changed = readBehaviours(genomes);
            }
            finally { ScenarioOptions.scheduleOptionsHook = null; }
            int differ = 0;
            for (int i = 0 ; i < baseline.size() ; ++i)
                if (!Objects.equals(baseline.get(i), changed.get(i))) ++differ;
            return differ == 0 ? "UNREAD (" + baseline.size() + " runs)" : "READ " + differ + '/' + baseline.size();
        }
        catch (Throwable t)
        {
            return "ERROR " + t;
        }
    }

    /** @return one line per claim on a {@link Schedule.Options} field of every item of random genomes (restricted to {@code only} if non-null) */
    static List<String> readAll(@Nullable Set<String> only)
    {
        List<String> out = new ArrayList<>();
        for (Item item : ITEMS)
        {
            if (item.search || (only != null && !only.contains(item.id))) continue;
            List<String> baseline = null;
            for (String claim : item.claims)
            {
                if (claim.startsWith("S.") || claim.startsWith("meta:")) continue;
                if (baseline == null) baseline = readBehaviours(materialised(item));
                out.add(String.format("%s %s %s", checkRead(item, claim, baseline), item.id, claim));
            }
        }
        // (a claim unread where it is claimed is checked again at 2 keys, where per-shard and Invalidate scope genes act)
        if (only != null) return out;
        Set<String> read = new TreeSet<>(), unread = new TreeSet<>();
        for (String line : out)
        {
            String[] f = line.split(" ");
            (f[0].equals("READ") ? read : unread).add(f[f.length - 1]);
        }
        unread.removeAll(read);
        Item keys2 = null;
        for (Item item : ITEMS) if (item.id.equals(READ_KEYS2)) keys2 = item;
        List<String> baseline = null;
        for (String claim : unread)
        {
            if (baseline == null) baseline = readBehaviours(materialised(keys2));
            String verdict = checkRead(keys2, claim, baseline);
            if (!verdict.startsWith("INACTIVE")) out.add(String.format("%s %s %s", verdict, keys2.id, claim));
        }
        return out;
    }

    /** the item in which claims unread where they are claimed are checked again (2 keys) */
    static final String READ_KEYS2 = "schedule-keys2-defaults";

    /**
     * @param reads the lines of {@link #readAll}
     * @return the claims that are read by no run and not listed, and the listed claims that a run reads
     */
    static List<String> readProblems(List<String> reads)
    {
        Set<String> checked = new TreeSet<>(), read = new TreeSet<>();
        for (String line : reads)
        {
            String[] f = line.split(" ");
            String claim = f[f.length - 1];
            if (f[0].equals("READ")) read.add(claim);
            if (f[0].equals("READ") || f[0].equals("UNREAD")) checked.add(claim);
        }
        List<String> out = new ArrayList<>();
        for (String claim : checked)
        {
            boolean listed = GENERATOR.containsKey(claim) || STREAM_ONLY.containsKey(claim);
            if (read.contains(claim) && listed) out.add(claim + " is read by a run but listed as " + (GENERATOR.containsKey(claim) ? "GENERATOR" : "STREAM_ONLY"));
            if (!read.contains(claim) && !listed) out.add(claim + " is read by no run (its claim holds through the generator's stream): list it in GENERATOR or STREAM_ONLY");
        }
        for (String claim : concat(GENERATOR.keySet(), STREAM_ONLY.keySet()))
            if (!checked.contains(claim)) out.add(claim + " is listed but not read-checked by any item (remove the listing)");
        return out;
    }

    /** @return one line per claim of every item (restricted to {@code only} if non-null) */
    static List<String> checkAll(@Nullable Set<String> only)
    {
        List<String> out = new ArrayList<>();
        for (Item item : ITEMS)
        {
            if (only != null && !only.contains(item.id)) continue;
            List<String> baseline = behaviours(item, ScenarioOptions.fromArgs(item.options));
            for (String claim : item.claims)
                out.add(String.format("%s %s %s", check(item, claim, baseline), item.id, claim));
        }
        return out;
    }

    /**
     * @return the items said to be prefixes of existing lines whose first runs are not the line's (by corpus name,
     *         and by actions)
     */
    static List<String> prefixMismatches()
    {
        List<String> out = new ArrayList<>();
        for (Item item : ITEMS)
        {
            if (item.line == null) continue;
            int runs = Math.min(item.runs, 5);
            String corpus = item.line.substring(0, item.line.indexOf(':'));
            Fingerprint fingerprint = new Fingerprint();
            Item prefix = new Item(item.id, item.line, item.config, item.options, item.seed, runs);
            prefix.search = item.search;
            prefix.randomSearch = item.randomSearch;
            if (item.search) fingerprint.search(corpus, item.config, prefix.newSearch(ScenarioOptions.fromArgs(item.options)), runs);
            else fingerprint.random(corpus, item.config, item.options, item.seed, runs);
            List<String> behaviours = behaviours(prefix, ScenarioOptions.fromArgs(item.options));
            for (int i = 0 ; i < runs ; ++i)
            {
                String[] line = fingerprint.lines.get(i).split(" ");
                String actions = line[4].substring("actions=".length());
                if (!item.line.equals(line[1]) || !behaviours.get(i).contains(' ' + actions + ' '))
                    out.add(item.id + " run " + i + ": " + behaviours.get(i) + " against " + fingerprint.lines.get(i));
            }
        }
        return out;
    }

    /** prints every target with its effective value at the schedule director's defaults (1 key) */
    static void list() throws IllegalAccessException
    {
        ScenarioOptions scenario = ScenarioOptions.fromArgs(SCHEDULE_NARROW);
        Schedule.Options options = scenario.scheduleOptions();
        for (Field f : optionsFields())
            System.out.println("OPTION " + f.getName() + ' ' + f.getType().getSimpleName() + ' ' + describe(f.get(options)));
        for (Field f : scenarioFields())
            System.out.println("SCENARIO S." + f.getName() + ' ' + f.getType().getSimpleName() + ' ' + describe(f.get(scenario)));
    }

    /**
     * checks every field at its value in the given options (a measurement aid for choosing items)
     * @param which "schedule", "keys2", "narrow" or the extra options of a features corpus at 1 key ("2:" for 2 keys)
     */
    static void triage(String which, int runs, String config) throws IllegalAccessException
    {
        Item probe = which.equals("schedule") ? schedule("triage", runs) : which.equals("keys2") ? scheduleKeys2("triage", runs)
                   : which.equals("narrow") ? narrow("triage", config, runs)
                   : which.startsWith("2:") ? feature2("triage", ' ' + which.substring(2), runs) : feature("triage", ' ' + which, runs);
        if (!config.equals(probe.config)) probe = new Item(probe.id, probe.line, config, probe.options, probe.seed, probe.runs);
        ScenarioOptions scenario = ScenarioOptions.fromArgs(probe.options);
        Schedule.Options options = scenario.scheduleOptions();
        List<String> claims = new ArrayList<>();
        for (Field f : optionsFields())
            claims.add(f.getName() + (f.getType() == boolean.class || f.getType().isEnum() ? "=" + (f.get(options) instanceof Enum ? ((Enum<?>) f.get(options)).name() : f.get(options)) : ""));
        for (Field f : scenarioFields())
            if (f.getType() != String.class)
                claims.add("S." + f.getName() + (f.getType() == boolean.class || f.getType().isEnum() ? "=" + (f.get(scenario) instanceof Enum ? ((Enum<?>) f.get(scenario)).name() : f.get(scenario)) : ""));
        long start = System.nanoTime();
        List<String> baseline = behaviours(probe, scenario);
        System.out.printf("TRIAGE baseline %d runs in %.1fs%n", runs, (System.nanoTime() - start) / 1e9);
        String filter = System.getProperty("triage.fields");
        Set<String> fields = filter == null ? null : new TreeSet<>(Arrays.asList(filter.split(",")));
        for (String claim : claims)
            if (fields == null || fields.contains(fieldOf(claim)))
                System.out.println("TRIAGE " + check(probe, claim, baseline) + ' ' + claim);
    }

    public static void main(String[] args) throws Exception
    {
        Set<String> only = null;
        for (int i = 0 ; i < args.length ; ++i)
        {
            switch (args[i])
            {
                default: throw new IllegalArgumentException("Invalid option: " + args[i]);
                case "-list": list(); System.exit(0);
                case "-only": only = new TreeSet<>(Arrays.asList(args[++i].split(","))); break;
                case "-read-only":
                {
                    List<String> reads = readAll(only);
                    for (String line : reads) System.out.println("READ-CLAIM " + line);
                    for (String problem : readProblems(reads)) System.out.println("READ-PROBLEM " + problem);
                    for (String problem : carryMismatches()) System.out.println("READ-PROBLEM carry changes a schedule drawn with the same options: " + problem);
                    System.exit(0);
                }
                case "-triage": triage(args[++i], Integer.parseInt(args[++i]), args[++i]); System.exit(0);
            }
        }
        for (String problem : unaccounted())
            System.out.println("UNACCOUNTED " + problem);
        if (only == null)
            for (String problem : prefixMismatches())
                System.out.println("PREFIX-MISMATCH " + problem);
        for (String line : checkAll(only))
            System.out.println("CLAIM " + line);
        List<String> reads = readAll(only);
        for (String line : reads)
            System.out.println("READ-CLAIM " + line);
        if (only == null)
            for (String problem : readProblems(reads))
                System.out.println("READ-PROBLEM " + problem);
        if (only == null)
            for (String problem : carryMismatches())
                System.out.println("READ-PROBLEM carry changes a schedule drawn with the same options: " + problem);
        System.exit(0);
    }
}
