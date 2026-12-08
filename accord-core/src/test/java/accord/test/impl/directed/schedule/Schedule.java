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

package accord.test.impl.directed.schedule;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import accord.utils.RandomSource;

/**
 * The genes of a run's schedule (plans/archive/REFACTOR_PLAN.md, section 3): the flows each transaction is to have, and the order in
 * which their macro events (parts) should happen.
 *
 * Each transaction has its original coordination ({@link FlowType#COORD}), zero or more recoveries
 * ({@link FlowType#REC}), and possibly a Waiting fetch ({@link FlowType#WAITING}). A flow is a chain: its start event,
 * then one early part per {@link Slot} (the requests and replies of the round's first recipients, its
 * {@link SlotGenes#shape cut}), with a crash point (after which the flow sends nothing, and hears nothing) at some
 * position in the chain. Each slot's late part (its other recipients) follows its early part, at any later position,
 * with a {@link Fate}.
 *
 * Every part has a priority in [0, 1]; chains are drawn so that a flow's priorities increase along it, and are
 * otherwise independent, so that the parts of different flows interleave uniformly at random. See
 * {@link ScheduleDirector} for how a schedule is enacted.
 */
public class Schedule
{
    public enum FlowType { COORD, REC, WAITING }

    /** a use's named members in its weights' order (levels, roles, anchors: R-simplify.md P4-P6), for weights written by name */
    public interface Vocabulary
    {
        int size();
        /** @return the position of the member this token names (its use's token or canonical name) */
        int indexOf(String token);
    }

    public enum RecoveryStart
    {
        /**
         * {@code Node.recover}, i.e. {@code PrepareRecovery}: a CheckStatus round to every shard (fetching the
         * transaction's definition, route and state), which then recovers, invalidates or propagates what it found
         */
        PREPARE,
        /**
         * {@code Recover.recover} with the transaction's definition and full route, as the harness knows them: the
         * recovery's BeginRecovery round at once (with no fast-path decision assumed, and no known executeAt)
         */
        RECOVER,
        /**
         * {@code Invalidate.invalidate} with the full route: a BeginInvalidation round at once, which invalidates only
         * if the protocol's rules allow it, and otherwise recovers (through {@code PrepareRecovery})
         */
        INVALIDATE
    }

    /**
     * Where a directly started recovery (or invalidation) of transaction X begins: placed by role (start placements REPLICA and WITNESS and start roles were retired, R-simplify.md P8). A witness
     * of a transaction is a replica some round of its consensus has reached (PreAccept, Accept, NotAccept, Commit,
     * CommitInvalidate, Read, Apply, BeginRecovery or BeginInvalidation, at any ballot), or a coordinator of one of
     * them that replicates it (which processes its own request locally). Y is a transaction conflicting with X (sharing
     * a shard, one of the two witnessing the other's kind), issued by the start position, chosen by the gene's index.
     * The roles partition the reachable nodes: Y's coordinator is only Y_COORD.
     */
    // (the placement roles: Roles.PLACEMENT, R-simplify.md P5: Y_COORD, BOTH, X_ONLY, Y_ONLY, NEITHER)

    /**
     * What the start node knows of X, which conditions the entry point (see
     * {@link Options#entryWeights})
     */
    public enum StartKnowledge
    {
        /** a witness of X */
        WITNESS,
        /** not a witness of X, but of Y, or Y's coordinator */
        UNSEEN,
        /** placed at NEITHER */
        NEITHER
    }

    /** The entry points a role-placed recovery may take, in the order its {@link FlowGenes#entryDraw} quantile maps them */
    public enum Entry { RECOVER, PREPARE, INVALIDATE, MAYBE_RECOVER }

    // (the delivery model is the interleaving model, RoundEngine, the only one; its text line "levels ..." carries the
    //  round events' genes and is required)

    /** the message for a positions schedule or reproducer */
    /** the message of every option, text line and token retired in the re-baselining (generation 5, A-control.md) */
    public static final String RETIRED = "retired in Track A's re-baselining (generation 5); replay at directed-burntest 321472c9, the last commit before it";
    /** the schedule generation (R-simplify.md P7): reproducers print it ({@code -schedule-defaults}), texts begin with it ({@code generation}) */
    public static final int GENERATION = 6;
    /**
     * the generations whose defaults are kept (reproducers {@code -schedule-defaults <g>} replay at them; texts of either
     * parse alike: a text is self-describing against the {@link Schedule} fields' initial values, which are generation
     * 5's, so the text format did not change with generation 6)
     */
    public static final int LEGACY_GENERATION = 5;

    /**
     * generation 6's per-flow fate modes as laws (Track A R52): SHARED only, MS's {@code "+fateSharedShare:0.1/0.35/0.6"},
     * in since queue 70 (2026-12-05: MRS passed the screen, pooled +10% vs M; MF's FINAL too trended negative in queue
     * 62 and stays an option); {@code ""} = out
     */
    static final String GEN6_FATE_MODE_LAWS = "+fateSharedShare:0.1/0.35/0.6";
    /**
     * generation 6's relation gene (Track A R55-R60, compilation 4, relQuiesceHolds OWN_FIRST, both its defaults): MR's
     * laws, in since queue 70 (with SHARED: MRS passed; MR alone lost privileged-coord-wp, p 0.03); {@code ""} = out
     * {@code "+relLateBlindDecided:0.05/0.15/0.3+relLateBlindAccepted:0.02/0.1/0.2+relEarlyAboveDep:0.02/0.07/0.15+relFocusChance:0.15+relContrast:0/0.3/0.6"},
     * or MRZ's (MR's and {@code "+relEarlyAboveBlindDecides:0.02/0.08/0.2+relEarlyCommittedBlind:0.01/0.06/0.15+relBridge:0.01/0.05/0.12+relPrivilegedBlind:0/0.04/0.1"})
     */
    static final String GEN6_RELATION_LAWS = "+relLateBlindDecided:0.05/0.15/0.3+relLateBlindAccepted:0.02/0.1/0.2+relEarlyAboveDep:0.02/0.07/0.15+relFocusChance:0.15+relContrast:0/0.3/0.6";
    /** generation 6's hold across a recovery (Track A R56, MH's): "" while out; in: {@code "holdChance=0.5,"} */
    static final String GEN6_HOLDS = "";
    /** generation 6's ELECTORATE mutation (R54's finding): an entry the run's shards read; one line to switch off ({@code ""}) */
    static final String GEN6_ELECTORATE_EDIT = "electorateEdit=READ,";
    /** generation 6's per-run laws: M's crash laws and structure (Track A R51) and recSameNodeChance (~0.1), then the fate modes */
    static final String GEN6_LAWS = "coordinatorCrashChance:0.2/0.55/0.9+firstRecoveryCrashChance:0/0.015/0.27+handoffCrashChance:0.5/0.75/1"
                                    + "+recCrashSuccessorOnly:0.5+crossCrash:0.5+recSameNodeChance:0/0.1/0.2" + GEN6_FATE_MODE_LAWS + GEN6_RELATION_LAWS;
    /**
     * generation 6's defaults as parameters over generation 5's (the field initialisers of {@link Options}): TJ (late
     * SEQUENCE with TOTAL fates, idle JUMP, the tail after the schedule; placement LOW with S4bO's options, kept as
     * screened: restSupersededDrop 0.6, seqOlderFirst 0.75, seqClock TAIL), RUN crashes with M's laws, G6 in every run
     * (gapShares' G6 share 1 with timeoutDelayWeights 0/1, R45), electorateExcessWeights 1/1/2 (R48). It must not set
     * the fields that {@code ScenarioOptions} mirrors as command-line options (checked by {@link Options#defaults})
     */
    public static final String GEN6 = "late=SEQUENCE,placeCoord=LOW,fateWeights=0.45/0.3/0.25,restSupersededDrop=0.6,neitherHeadChances=0.2/0.5,"
                                      + "neitherQuorum=true,seqHeadRank=true,placeAwayFromCoords=true,homeCoordChance=0.25,seqOlderFirst=0.75,"
                                      + "seqClock=TAIL,seqFate=TOTAL,idle=JUMP,crashModel=RUN,gapShares=0.5/0.5/0.5/1,timeoutDelayWeights=0/1,"
                                      + "electorateExcessWeights=1/1/2," + GEN6_ELECTORATE_EDIT + GEN6_HOLDS + "laws=" + GEN6_LAWS;

    /** whether replies are delivered as produced, or by reply levels (R-interleaving.md 4.1) */
    public enum Replies { IMMEDIATE, LEVELLED }

    /** a round's mode (R-interleaving.md 4.3): which of composition and catch-up it draws */
    public enum Mode { NONE, COMPOSE, CATCH_UP, BOTH, DRAIN }

    /**
     * how a round's late part (its recipients outside the cut) is delivered under LEVELS: ROUND (generation 5): one fate
     * for the whole part at the event, and the delivered part released in blocks by later rounds' catch-up and
     * composition levels and the liveness rules; SEQUENCE (the user's design, 2026-11-29): the round's own sequence of
     * segments (further cuts to levels, then the rest's fate), each at a slot drawn uniformly over the round events left
     * after the previous one (see {@link RoundGenes#seq}, A-control.md Design "Late messages")
     */
    public enum Late { ROUND, SEQUENCE }

    /** how often recoveries start at, or steer their quorums to, X's original coordinator: LEGACY (generation 5) or LOW */
    public enum PlaceCoord { LEGACY, LOW }
    /** when a crash at a slot its flow never sends fires (RoundEngine#fireDeadCrashes): IMMEDIATE (legacy), as soon as nothing of the flow is in flight; QUIESCENT, only once the director and its tail have nothing else to do (so a coordinator between its last reply and its next send, local work pending, is not crashed in that window) */
    public enum DeadCrash { IMMEDIATE, QUIESCENT }
    /**
     * the liveness waiter rule (RoundEngine#redecide, step 6; R-tail.md P1): SHORT (legacy), a held message of a live
     * flow's latest round that is short of its quorum or reply level (RoundEngine#isShort); CALLBACK, that rule and
     * then any held message whose reply a live coordination awaits (a registered callback, its flow not crashed: e.g.
     * a status check's or an Await's full quorum, the fast path's votes, a superseded round still awaited)
     */
    public enum Waiter { SHORT, CALLBACK }
    /** see {@link Options#electorateEdit} */
    public enum ElectorateEdit { ANY, READ }
    /**
     * the clock of {@link Late#SEQUENCE}'s segment slots (R-tail.md P3): EVENTS (legacy), the round events opened;
     * TAIL, those and the liveness tail's decisions, so that a segment whose slot lies past the events the run has
     * left (the horizon is an estimate) fires between the tail's actions instead of waiting for the drain
     */
    public enum SeqClock { EVENTS, TAIL }

    /**
     * Under {@link Late#SEQUENCE}, whether the liveness rules may bring a held delivery forward (R-tail.md P5, the
     * user's decision of 2026-11-30). RULES (legacy): the anchor rule (D), the waiter rule and, under waiter=CALLBACK,
     * the callback rule release a held message a waiter needs by firing its sequence's next segment early. TOTAL: a
     * round's delivery plan is complete when its round opens (its cuts at their slots, then its rest's fate, DELIVER
     * at its own slot, else DROP or FAIL), so those rules release nothing a sequence holds: a waiter waits for the next
     * slot or times out, an anchor waits for its level or falls back. The clock still moves when nothing else can (the
     * earliest due segment fires at quiescence), and the drain at the work's end is unchanged; with seqClock=EVENTS
     * slots past the run's events still wait for the drain (use seqClock=TAIL). Text {@code seqFate total}
     */
    public enum SeqFate { RULES, TOTAL }

    /**
     * What happens when nothing scheduled can proceed while scheduled slots remain (the user's decision of 2026-12-01:
     * the tail acts only once the run's schedule is exhausted). TAIL (legacy): the liveness tail acts (timeouts,
     * progress log runs, recoveries), its decisions advancing the slot clock under seqClock=TAIL; the earliest due
     * segment fires only once the tail has nothing to do, and a registered coordinator timeout (G6) whose number of
     * events has not come waits for the tail. JUMP: before the work is complete, and before quiescence fallbacks and
     * the tail, the clocks jump to the earliest scheduled slot left, a segment holding messages (under {@link
     * Late#SEQUENCE}) or a registered timeout still awaited (ties: the segment), and what is then due fires (fates
     * unchanged; only idle time is compressed; both clocks advance by the jump); the tail acts only when none remains.
     * Text {@code idle jump}
     */
    public enum Idle { TAIL, JUMP }

    /**
     * How the generator plans flows' crashes (the user's decision of 2026-11-30: far fewer crashes, original and
     * recovery coordinators' rates separate, recoveries' decaying). LEGACY: each original coordinator crashes with
     * {@link Options#coordinatorCrashChance}, drawn again by {@link #interleaveRecoveries} for a transaction it gives a
     * recovery (so about 0.675 per transaction), and a recovery followed by another planned crashes with {@link
     * Options#firstRecoveryCrashChance}. RUN (per transaction, the user's decisions of 2026-12-01; meta-randomised):
     * each run draws the original coordinators' crash chance c and the first recoveries' chance r by its {@link
     * CrashLaw}; each transaction's coordinator crashes with c (drawn once: interleaved recoveries do not draw again),
     * and its k-th planned recovery (the last included) with r d^(k-1), the decay d uniform in [0, min(0.9, 2 {@link
     * Options#recoveryCrashDecay})]. Unplanned flows draw no crashes in either; a recovery {@link
     * #interleaveRecoveries} adds crashes as a first recovery. Generation only (crash genes are explicit in the text
     * form). (Before 2026-12-01, RUN drew per-run targets, coordCrashesPerRun and recoveryCrashesPerRun, divided over
     * the transaction count; at 21ef6526 its law was today's DOUBLING with coordCrashMax 0.6.)
     */
    public enum CrashModel { LEGACY, RUN }

    /**
     * Under {@link CrashModel#RUN}, the laws of a run's crash chances (the user's decision of 2026-12-01, 13:35: a high
     * maximum, but runs biased towards a modest rate, visiting both low and high rates less often). TRIANGULAR: the
     * original coordinators' chance triangular over [{@link Options#coordCrashMin}, {@link Options#coordCrashMax}] with
     * its mode at {@link Options#coordCrashMode}; the first recoveries' triangular over [0, {@link Options#recCrashMax}] with its mode at
     * {@link Options#recCrashMode} (rarer). DOUBLING (21ef6526's): the coordinators' uniform over [0, min(cap,
     * coordCrashMax)], the recoveries' by {@link Options#recCrashMin} and {@link Options#recCrashPerDoubling} up to
     * {@link Options#crashChanceCap}. The decay per successive recovery is the same in both.
     */
    public enum CrashLaw { TRIANGULAR, DOUBLING }

    /**
     * Who runs Home progress log entries (R-tail.md P2, the user's decision of 2026-11-30). TAIL (legacy): only the
     * liveness tail (progressLogChance 0). GENES: each planned transaction's successive Home runs are genes drawn
     * lazily, by keyed hashes, as its Home entries appear: run j (from 0) is planned with {@link
     * Options#homeRunChance} (none past {@link Options#homeRunMax}; once one is not planned, the transaction's
     * scheduled runs end), its slot uniform over the next {@link Options#homeRunSpread} ticks of its clock (round events
     * opened and the liveness tail's decisions), its node by a placement role drawn from {@link Options#placeWeights}
     * (as a recovery's: placeCoord and placeAway apply, and its void fallback) among the reachable nodes then holding its Home entry. The tail
     * runs Home entries of transactions whose scheduled runs are pending only at {@link Options#homeProtocolShare}
     * (a keyed coin per pick; the protocol's own choice of entry, so that the progress log stays tested), or when it
     * has nothing else; after the scheduled runs end it runs them as before (the fallback). Text {@code homeRuns
     * genes <chance> <spread> <max> <share> <placeWeights>}
     */
    public enum HomeRuns { TAIL, GENES }

    /**
     * one segment of a round's delivery sequence (Late#SEQUENCE): a further cut to a reach level, or (level null) the
     * rest, which takes the round's fate; u places it uniformly over the round events left after the previous segment
     */
    public static final class Segment
    {
        public @javax.annotation.Nullable Levels.Level level;
        public float u;
        public Segment(@javax.annotation.Nullable Levels.Level level, float u) { this.level = level; this.u = u; }
        public String toText() { return (level == null ? "" : level.toString()) + '@' + u; }
        static Segment parse(String text)
        {
            int at = text.indexOf('@');
            return new Segment(at == 0 ? null : Levels.REACH.parse(text.substring(0, at)), Float.parseFloat(text.substring(at + 1)));
        }
    }

    // (a round's cut level: Levels.Level by the ladder Levels.CUT, R-simplify.md P4)

    /**
     * One round's genes (R-interleaving.md 4.2), by the round's key: its cut level (and
     * fraction, for RANDOM), the seed of its cut's rank, the fate of its recipients outside the cut, and its order seed.
     * A round without explicit genes draws them by a keyed hash of {@link #levelsSeed} and its key. Text:
     * {@code round <key> <cut>[:<fraction>] <cutSeed> <fate> <ordSeed>}
     */
    public static final class RoundGenes
    {
        public Levels.Level cut;
        public float fraction;
        public long cutSeed, ordSeed;
        public Fate fate;
        /** the round's mode and the seed of its keyed level draws (text {@code <mode>:<seed>}) */
        public Mode mode;
        public long modeSeed;
        /** under {@link Replies#LEVELLED}, the replies the round's coordinator hears as they come (the rest are pending) */
        public Levels.Level reply = Levels.Level.ALL;
        /**
         * if non-null, the genes of the round's shards after the first (R-interleaving.md 4.7; text {@code
         * shards=<cut>[:<fraction>]/<fate>/<reply>,...}); shards beyond the list, and every shard if null, take the
         * round's own
         */
        public @javax.annotation.Nullable List<ShardGenes> shards;
        /**
         * if non-null, explicit levels of single (S, P) draws (R-interleaving.md 4.2 {@code cu.}): by {@code
         * <key of P>|<out|in|rep>|<shard index>}, the catch-up (Levels.Level), composition (Levels.Level) or reply
         * catch-up (Levels.Level) level's name; text {@code cu.<key of P>=<scope>:<shard>:<level>}
         */
        public @javax.annotation.Nullable java.util.TreeMap<String, String> cu;
        /** if non-null, the round's slow level (R-gaps.md G3; text {@code slow=<level>}); null: drawn by key ({@link Schedule#drawnSlow}) */
        public @javax.annotation.Nullable Levels.Level slow;
        /**
         * if non-null, the round's timeout class (R-gaps.md G6; text {@code to=TAIL} or {@code to=EVENTS:<n>}): 0 for
         * TAIL, else the number of round events; null: drawn by key ({@link Schedule#drawnTimeout})
         */
        public @javax.annotation.Nullable Integer timeoutEvents;
        /** if non-null, the fate of the round's replies held under LEVELLED (R-gaps.md G1; text {@code rfate=}); null: drawn by key ({@link Schedule#drawnReplyFate}) */
        public @javax.annotation.Nullable Fate rfate;
        /**
         * under {@link Late#SEQUENCE}, if non-null, the round's delivery sequence (text {@code seq=<level>@<u>,...,@<u>}):
         * its intermediate segments, then the rest (level null, the round's fate); null: drawn by key ({@link Schedule#drawnSequence})
         */
        public @javax.annotation.Nullable List<Segment> seq;

        public RoundGenes(Levels.Level cut, float fraction, long cutSeed, Fate fate, long ordSeed, Mode mode, long modeSeed, Levels.Level reply)
        {
            this(cut, fraction, cutSeed, fate, ordSeed, mode, modeSeed);
            this.reply = reply;
        }

        public RoundGenes(Levels.Level cut, float fraction, long cutSeed, Fate fate, long ordSeed, Mode mode, long modeSeed)
        {
            this.cut = cut;
            this.fraction = fraction;
            this.cutSeed = cutSeed;
            this.fate = fate;
            this.ordSeed = ordSeed;
            this.mode = mode;
            this.modeSeed = modeSeed;
        }

        public String toText()
        {
            StringBuilder sb = new StringBuilder(cut + (cut == Levels.Level.RANDOM ? ":" + fraction : "") + ' ' + cutSeed + ' ' + fate + ' ' + ordSeed + ' ' + mode + ':' + modeSeed + ' ' + reply);
            // (per shard with no shard but the first: "shards=none", so that a materialised round stays per shard, Track A
            //  generation 6: else its ALL cut takes the shortcut, skipping the rank heads and neitherQuorum's lowering)
            if (shards != null && shards.isEmpty())
                sb.append(" shards=none");
            if (shards != null && !shards.isEmpty())
            {
                sb.append(" shards=");
                for (int i = 0 ; i < shards.size() ; ++i) sb.append(i == 0 ? "" : ",").append(shards.get(i).toText());
            }
            if (cu != null)
            {
                for (java.util.Map.Entry<String, String> e : cu.entrySet())
                {
                    String[] f = e.getKey().split("\\|");
                    sb.append(" cu.").append(f[0]).append('=').append(f[1]).append(':').append(f[2]).append(':').append(e.getValue());
                }
            }
            if (slow != null) sb.append(" slow=").append(slow);
            if (rfate != null) sb.append(" rfate=").append(rfate);
            if (seq != null)
            {
                sb.append(" seq=");
                for (int i = 0 ; i < seq.size() ; ++i) sb.append(i == 0 ? "" : ",").append(seq.get(i).toText());
            }
            if (timeoutEvents != null) sb.append(" to=").append(timeoutEvents == 0 ? "TAIL" : "EVENTS:" + timeoutEvents);
            return sb.toString();
        }

        static RoundGenes parse(String[] tokens, int from)
        {
            String[] cut = tokens[from].split(":");
            String[] mode = tokens.length > from + 4 ? tokens[from + 4].split(":") : new String[] { "NONE", "0" };
            RoundGenes genes = new RoundGenes(Levels.CUT.parse(cut[0]), cut.length > 1 ? Float.parseFloat(cut[1]) : 0, Long.parseLong(tokens[from + 1]),
                                              Fate.valueOf(tokens[from + 2]), Long.parseLong(tokens[from + 3]), Mode.valueOf(mode[0]), Long.parseLong(mode[1]),
                                              tokens.length > from + 5 ? Levels.REPLY.parse(tokens[from + 5]) : Levels.Level.ALL);
            for (int i = from + 6 ; i < tokens.length ; ++i)
            {
                if (tokens[i].startsWith("shards="))
                {
                    genes.shards = new ArrayList<>();
                    if (!tokens[i].equals("shards=none"))
                        for (String shard : tokens[i].substring("shards=".length()).split(","))
                            genes.shards.add(ShardGenes.parse(shard));
                }
                else if (tokens[i].startsWith("seq="))
                {
                    genes.seq = new ArrayList<>();
                    for (String segment : tokens[i].substring("seq=".length()).split(","))
                        genes.seq.add(Segment.parse(segment));
                }
                else if (tokens[i].startsWith("rfate="))
                    genes.rfate = Fate.valueOf(tokens[i].substring("rfate=".length()));
                else if (tokens[i].startsWith("to="))
                    genes.timeoutEvents = tokens[i].equals("to=TAIL") ? 0 : Integer.parseInt(tokens[i].substring("to=EVENTS:".length()));
                else if (tokens[i].startsWith("slow="))
                    genes.slow = Levels.SLOW.parse(tokens[i].substring("slow=".length()));
                else if (tokens[i].startsWith("cu."))
                {
                    int eq = tokens[i].lastIndexOf('=');
                    String[] f = tokens[i].substring(eq + 1).split(":");
                    if (genes.cu == null) genes.cu = new java.util.TreeMap<>();
                    genes.cu.put(tokens[i].substring(3, eq) + '|' + f[0] + '|' + f[1], f[2]);
                }
            }
            return genes;
        }
    }

    /**
     * @return the genes a round without explicit ones draws, by a keyed hash of
     *         {@link #levelsSeed} and its key (so that a mutation can materialise them as an explicit {@code round} line)
     */
    public RoundGenes drawnRoundGenes(String key, Levels.RoundKind kind)
    {
        long u = mix(levelsSeed ^ mix(drawKey(key).hashCode()));
        float[] weights = (kind == Levels.RoundKind.PRE_ACCEPT && preAcceptCutWeights != null ? preAcceptCutWeights : cutLevelWeights).clone();
        if (kind != Levels.RoundKind.PRE_ACCEPT) weights[Levels.CUT.index(Levels.Level.FAST)] = 0;
        Levels.Level cut = Levels.CUT.at(pickIndex(weights, unitOf(mix(u + 1))));
        Fate fate = Fate.values()[pickIndex(fateWeights, unitOf(mix(u + 3)))];
        boolean active = late != Late.SEQUENCE && unitOf(mix(u + 6)) < kindActivity[kind.ordinal()];
        Mode mode = active ? Mode.values()[1 + pickIndex(modeWeights, unitOf(mix(u + 7)))] : Mode.NONE;
        Levels.Level reply = Levels.Level.ALL;
        if (replies == Replies.LEVELLED)
        {
            float[] replyWeights = replyLevelWeights.clone();
            if (kind != Levels.RoundKind.PRE_ACCEPT) replyWeights[Levels.REPLY.index(Levels.Level.FAST)] = 0;
            reply = Levels.REPLY.at(pickIndex(replyWeights, unitOf(mix(u + 9))));
        }
        return new RoundGenes(cut, (float) unitOf(mix(u + 2)), mix(u + 4), fate, mix(u + 5), mode, mix(u + 8), reply);
    }

    /**
     * @return under {@link Options#slowLevelWeights}, the slow level a round without an explicit one draws (R-gaps.md
     *         G3): NONE unless the round is considered (the round's activity draw, as its mode's), else by the weights
     *         (FAST_EXCLUDED only for PreAccept, renormalised otherwise), keyed by the round key (salt {@code u+14}; u+10 is the per-shard draw's, RoundEngine#perShard)
     */
    public Levels.Level drawnSlow(String key, Levels.RoundKind kind)
    {
        if (slowLevelWeights == null) return Levels.Level.NONE;
        long u = mix(levelsSeed ^ mix(drawKey(key).hashCode()));
        if (!(unitOf(mix(u + 6)) < kindActivity[kind.ordinal()])) return Levels.Level.NONE;
        float[] weights = slowLevelWeights.clone();
        if (kind != Levels.RoundKind.PRE_ACCEPT) weights[Levels.SLOW.index(Levels.Level.FAST_EXCLUDED)] = 0;
        return Levels.SLOW.at(pickIndex(weights, unitOf(mix(u + 14))));
    }

    /**
     * @return under {@link Options#replyFateWeights}, the fate of the held replies of a round without an explicit one
     *         (R-gaps.md G1): DELIVER or DROP by the weights, keyed by the round key (salt {@code u+11}); DELIVER without
     */
    public Fate drawnReplyFate(String key)
    {
        if (replyFateWeights == null) return Fate.DELIVER;
        long u = mix(levelsSeed ^ mix(drawKey(key).hashCode()));
        return pickIndex(replyFateWeights, unitOf(mix(u + 11))) == 1 ? Fate.DROP : Fate.DELIVER;
    }

    /**
     * @return under {@link Late#SEQUENCE}, the delivery sequence a round without an explicit one draws: 0 to 2
     *         intermediate segments by {@link #lateLengthWeights} (salt {@code u+15}), their levels by the catch-up
     *         weights of the round's kind without NONE (salts {@code u+16}, {@code u+17}), in ascending order with
     *         repeats merged, then the rest; each segment's u at salts {@code u+20} on
     */
    public List<Segment> drawnSequence(String key, Levels.RoundKind kind)
    {
        long u = mix(levelsSeed ^ mix(drawKey(key).hashCode()));
        int n = pickIndex(lateLengthWeights, unitOf(mix(u + 15)));
        float[] weights = catchUpWeightsOf(kind).clone();
        weights[0] = 0;
        java.util.TreeSet<Integer> levels = new java.util.TreeSet<>();
        for (int i = 0 ; i < n ; ++i)
            levels.add(pickIndex(weights, unitOf(mix(u + 16 + i))));
        List<Segment> seq = new ArrayList<>();
        int i = 0;
        for (int level : levels)
            seq.add(new Segment(Levels.REACH.at(level), (float) unitOf(mix(u + 20 + i++))));
        seq.add(new Segment(null, (float) unitOf(mix(u + 20 + i))));
        return seq;
    }

    /** the catch-up levels' weights of a round kind (in {@link Levels#REACH}'s order) */
    float[] catchUpWeightsOf(Levels.RoundKind kind)
    {
        switch (kind)
        {
            case PRE_ACCEPT: return catchUpPreAccept;
            case ACCEPT: case RECOVER: return catchUpAccept;
            case COMMIT: case APPLY: return catchUpCommit;
            default: return catchUpAux;
        }
    }

    /** the round events over which {@link #drawnTimeout} spreads a timeout (as RoundEngine's heal delays) */
    static final int TIMEOUT_EVENTS = 16;

    /**
     * @return under {@link Options#timeoutDelayWeights}, the timeout class a round without an explicit one draws
     *         (R-gaps.md G6): 0 for TAIL, else EVENTS' 1 + floor(u x 16) round events; keyed by the round key (class at
     *         salt {@code u+12}, events at {@code u+13}); 0 without the weights
     */
    public int drawnTimeout(String key)
    {
        if (timeoutDelayWeights == null) return 0;
        long u = mix(levelsSeed ^ mix(drawKey(key).hashCode()));
        if (pickIndex(timeoutDelayWeights, unitOf(mix(u + 12))) == 0) return 0;
        return 1 + (int) (unitOf(mix(u + 13)) * TIMEOUT_EVENTS);
    }

    /** the keyed draws' index pick: by cumulative weight, the last positive weight if past the end */
    /** the profile names of {@link Options#preAcceptCutProfileWeights} */
    public static final String[] CUT_PROFILES = { "PRIMARY", "HALF", "BASE" };

    /** @return the profile index a run with this levels seed draws under {@link Options#preAcceptCutProfileWeights}, or -1 if none is drawn */
    public static int preAcceptCutProfileIndex(Options options, long levelsSeed)
    {
        if (options.preAcceptCutProfileWeights == null || options.preAcceptCutWeights == null)
            return -1;
        return pickIndex(options.preAcceptCutProfileWeights, unitOf(mix(levelsSeed ^ 0xC07F11E5EEDL)));
    }

    /** @return the run's PreAccept first-cut weights: {@link Options#preAcceptCutWeights}, or its drawn profile's */
    static float[] preAcceptCutProfile(Options options, long levelsSeed)
    {
        float[] primary = options.preAcceptCutWeights;
        int profile = preAcceptCutProfileIndex(options, levelsSeed);
        if (profile <= 0)
            return primary == null ? null : primary.clone();
        if (profile == 2)
            return null;
        float[] half = new float[primary.length];
        for (int i = 0 ; i < half.length ; ++i)
            half[i] = (primary[i] + (i < options.cutLevelWeights.length ? options.cutLevelWeights[i] : 0f)) / 2;
        return half;
    }

    static int pickIndex(float[] weights, double u)
    {
        float total = 0;
        for (float w : weights) total += w;
        double r = u * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0 && weights[i] > 0) return i;
        }
        for (int i = weights.length - 1 ; i >= 0 ; --i) if (weights[i] > 0) return i;
        return 0;
    }

    /** the keyed draws' mixer (as {@code RoundEngine.mixKey}) */
    static long mix(long z)
    {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    static double unitOf(long hash)
    {
        return (hash >>> 11) * 0x1.0p-53;
    }

    /** a shard's own cut level (and fraction), fate and reply level (see {@link RoundGenes#shards}) */
    public static final class ShardGenes
    {
        public final Levels.Level cut;
        public final float fraction;
        public final Fate fate;
        public final Levels.Level reply;

        public ShardGenes(Levels.Level cut, float fraction, Fate fate, Levels.Level reply)
        {
            this.cut = cut; this.fraction = fraction; this.fate = fate; this.reply = reply;
        }

        String toText()
        {
            return cut + (cut == Levels.Level.RANDOM ? ":" + fraction : "") + '/' + fate + '/' + reply;
        }

        static ShardGenes parse(String text)
        {
            String[] f = text.split("/");
            String[] cut = f[0].split(":");
            return new ShardGenes(Levels.CUT.parse(cut[0]), cut.length > 1 ? Float.parseFloat(cut[1]) : 0, Fate.valueOf(f[1]), Levels.REPLY.parse(f[2]));
        }
    }

    /** who chooses the source of a coordination that asks one replica, then the next (see {@link Sources}) */
    public enum SourceChoice
    {
        /** the implementation's sorter ({@code SizeOfIntersectionSorter}), as before */
        IMPLEMENTATION,
        /** the director's sorter, by a rank over the candidates' knowledge (plans/tracks/R-interleaving.md 4.6) */
        SORTER
    }

    /**
     * The fetch gate (written to the text form as {@code fetchGate PHASE}, with {@code fetchPhase}): a Waiting fetch of a
     * transaction (a progress log Waiting run for it: planned, unplanned or in the liveness tail) may begin with a chance
     * by the transaction's {@link FetchPhase} ({@link Schedule#fetchChances}), decided per (transaction, node, phase) by
     * a hash of {@link Schedule#fetchSeed}: a declined fetch is not offered again at that node until the phase changes
     * (then drawn afresh). Recoveries' own passes and fetches inside coordination or execution are not gated (see
     * {@code Tail#fetchLevel}). The liveness tail runs a declined fetch if nothing else can proceed (counted), so that
     * runs stay work-conserving. (The gates NONE and DISSEMINATED were retired in R-simplify.md P8.)
     */
    /** How far a transaction has got, in the director's view, for the fetch gate */
    public enum FetchPhase
    {
        /** no decision round sent (PreAccept, Accept) */
        UNDECIDED,
        /** a decision round sent, none of it Stable, not all finished (e.g. a slow-path Commit in flight) */
        COMMIT_IN_FLIGHT,
        /** a Stable (or Read or Apply) round sent, not all decision rounds finished */
        STABLE_IN_FLIGHT,
        /** every decision round sent has finished (as the retired gate DISSEMINATED waited for) */
        DISSEMINATED
    }

    /** @return the name of a flow's gene {@code i} in the text form, {@code R<i>} (genes are bound to steps in the order they occur) */
    static String slotName(int i)
    {
        return "R" + i;
    }

    /** @return the index of the gene named ({@link #slotName}, or a slot's name as written when genes were bound by kind) */
    static int slotIndex(String name)
    {
        if (name.length() > 1 && name.charAt(0) == 'R' && Character.isDigit(name.charAt(1)))
            return Integer.parseInt(name.substring(1));
        return Slot.valueOf(name).ordinal();
    }

    /**
     * The macro positions of a coordination: each round of a flow is mapped to one (e.g. a recovery's NotAccept to
     * {@link #ACCEPT}, and a coordinator's Stable and Read rounds to {@link #COMMIT})
     */
    public enum Slot
    {
        /** the first round: PreAccept for the original coordinator, BeginRecovery for a recovery */
        FIRST, ACCEPT, COMMIT, APPLY
    }

    /** what becomes of a late part's requests */
    public enum Fate
    {
        DELIVER,
        /** lost: the sender then times out awaiting the reply, at a later point in the schedule */
        DROP,
        /** the sender learns at once that the request failed */
        FAIL
    }

    /**
     * Which node a fault isolates, relative to the run's flows (so that the same genes mean the same in other runs of
     * the configuration); resolved when the fault happens, and deferred until it can be
     */
    // (node fault targets: Roles.FAULT_TARGETS, R-simplify.md P5: ANY, X_COORD, RECIPIENT, RECOVERER, NODE)

    /**
     * A node fault: the node is isolated (sends and receives nothing) from its anchor (see RoundEngine#faultAnchor) until
     * its heal (or, if it has none, until nothing else can proceed)
     */
    public static final class FaultGenes
    {
        public Roles.Role target;
        /** for {@link Roles.Role#ANY}, the node's index; otherwise the transaction ({@code op}) */
        public int index;
        /** for {@link Roles.Role#RECIPIENT}, the coordinator's round index, whether outside its cut, and which recipient */
        public int slot, recipient;
        public boolean late;
        /** for {@link Roles.Role#RECOVERER}, the recovery (from 1) */
        public int recovery;
        /** the heal's delay, a fraction of RoundEngine#HEAL_EVENTS round events after the fault (text {@code heal=}), or NaN if it has none */
        public double heal = Double.NaN;

        @Override
        public String toString()
        {
            String what;
            switch (target)
            {
                default: throw new AssertionError();
                case ANY: what = "node#" + index; break;
                case X_COORD: what = "T" + index + ".coordinator"; break;
                case RECIPIENT: what = "T" + index + '.' + Slot.values()[slot] + (late ? ".late" : ".early") + ".recipient#" + recipient; break;
                case RECOVERER: what = "T" + index + ".REC" + recovery + ".node"; break;
                case NODE: what = "n" + index; break;
            }
            return "isolate " + what + (Double.isNaN(heal) ? "" : String.format(" heal %.3f", heal));
        }
    }

    public static final class LocalTimeoutGenes
    {
        public String type;
        public int nth = 1;

        @Override
        public String toString()
        {
            return "type=" + type + " nth=" + nth;
        }
    }

    public static final class FlowGenes
    {
        public final int op;
        public final FlowType type;
        /** for recoveries, the index (from 1) among the transaction's recoveries */
        public final int index;
        /** the number of the flow's round indices (crashes and recipient faults name one: {@link Slot}'s names) */
        public final int slots;
        /** the round index the flow crashes at (at the reply level RoundEngine draws for it), or -1 if the flow does not crash */
        public int crashAfter = -1;
        /** (measurement only, not in the text form) where the generator drew the crash: coord, cross (interleaved recoveries'), rec; null if not drawn by the generator */
        public transient String crashSource;
        /**
         * whether the flow's crash also takes its node down (isolated, so it no longer answers as a replica either), and,
         * if not NaN, when the node comes back, a fraction of RoundEngine#HEAL_EVENTS round events after the crash (text: flow token
         * {@code crashNode} or {@code crashNode=<u>}; see {@link Options#crashNodeChance})
         */
        public boolean crashNode;
        public double crashHeal = Double.NaN;
        /** if non-negative, the id of the node at which the flow must start (for recoveries and Waiting fetches; never drawn) */
        public int node = -1;
        /**
         * for recoveries started by the director: if non-null, an explicit entry point (text: flow token
         * {@code entryPoint=<entry>}; never drawn: tools set it), else the one {@link #entryDraw} chooses
         */
        public @javax.annotation.Nullable Entry entryPoint;
        /**
         * for recoveries started by the director: the role of the node it starts at (null if
         * not drawn), and the index that chooses the node within the role, and Y (text: flow token
         * {@code place=<role>:<index>}); see {@link Roles#PLACEMENT}, {@link #drawPlace}
         */
        public @javax.annotation.Nullable Roles.Role place;
        public int placeIndex;
        /**
         * the quantile that chooses the entry point from the distribution of the start node's
         * {@link StartKnowledge} by {@link Options#entryWeights} (text: flow token {@code entry=<u>}; R-simplify.md O8:
         * the entry point is drawn once, here); NaN if not drawn (PrepareRecovery, unless {@link #entryPoint})
         */
        public float entryDraw = Float.NaN;
        /** the index choosing the shard a direct Invalidate is given (text: flow token {@code shard=<i>}); -1 if not drawn */
        public int shardIndex = -1;
        /**
         * if non-null, local timeouts the flow's node fires as soon as they are registered, before the local work they
         * guard completes (e.g. the coordinator's LocalExecute while its privileged vote commits: the self-recipient's
         * fate in its round); each the {@code nth} (from 1) of the given class (see {@link Rounds#classify}) registered at
         * the flow's node for its transaction. Never drawn (yet)
         */
        public @javax.annotation.Nullable List<LocalTimeoutGenes> localTimeouts;

        FlowGenes(int op, FlowType type, int index, int slotCount)
        {
            this.op = op;
            this.type = type;
            this.index = index;
            this.slots = slotCount;
        }

        public String label()
        {
            return "T" + op + '.' + type + (type == FlowType.REC || (type == FlowType.WAITING && index > 1) ? Integer.toString(index) : "");
        }

        /** @return the position of a chain element after {@code after}, for a uniform draw {@code u} */
        @Override
        public String toString()
        {
            return label() + (crashAfter >= 0 ? " crash after " + crashAfter : "");
        }
    }

    public static final class Options
    {
        public float coordinatorCrashChance = 0.5f;
        /** with a crashed coordinator, the chance of a second recovery (the first of which crashes, with {@link #firstRecoveryCrashChance}) */
        public float secondRecoveryChance = 0.3f;
        /**
         * under {@link CrashModel#RUN} (Track A R50; false: legacy): interleaved recoveries crash a live coordinator at
         * the run's coordinator chance before adding its recovery, as LEGACY's second draw does (raising crashes per
         * transaction in runs of two or more transactions from c to c + (1 - c)(1 - competing) c)
         */
        public boolean crossCrash = false;
        /**
         * under {@link CrashModel#RUN} (Track A R50; false: legacy): only a recovery followed by another planned one may
         * crash (at the run's first-recovery chance, decayed), as under LEGACY, so that a recovery's crash is a handoff
         * to a planned successor and a second recovery is mostly a successor rather than a concurrent competitor
         */
        public boolean recCrashSuccessorOnly = false;
        /**
         * under {@link #recCrashSuccessorOnly} (Track A R51; negative, the default: {@link #firstRecoveryCrashChance}): the
         * crash chance of a recovery followed by another planned one (a handoff), so that per-run laws can give handoffs a
         * high chance and the any-recovery structure a rare one
         */
        public float handoffCrashChance = -1f;
        /**
         * the share of planned flows whose rounds all draw their genes with the flow's key (SHARED: one total fate per
         * recipient across the flow's rounds; Track A R52, the user's decision of 2026-12-03; 0, the default: none); see
         * {@link Schedule#drawKey}
         */
        public float fateSharedShare = 0f;
        /** the share of planned flows whose decision rounds (COMMIT and APPLY kinds) draw with one flow key (FINAL); the rest FRESH (0, the default) */
        public float fateFinalShare = 0f;
        /**
         * the share of planned flows with two fates per recipient (SPLIT; Track A R54, BC's not-accept-precommitted
         * pattern, B-rules.md "(c), round search"): one shared by the flow's ballot rounds (PreAccept, BeginRecovery and
         * BeginInvalidation, Accept and NotAccept, Commit, Stable, StableThenRead and CommitInvalidate: the PA, BR, AC and
         * CM keys) and an independent one for its Apply rounds (AP); the other rounds (CheckStatus, Await, ...) FRESH
         * (0, the default: none); see {@link Schedule#drawKey}
         */
        public float fateSplitShare = 0f;
        /**
         * the relation gene's weights (Track A R55, R-coverage.md Part C; A-control.md "The relation gene"): per planned
         * recovery R of X and key k of X shared with a conflicting planned transaction, the chance of LATE_BLIND_DECIDED
         * (B1: a later L decided at R's quorum without X), LATE_BLIND_ACCEPTED (B3: L accepted, undecided, without X) and
         * EARLY_ABOVE_DEP (B4a: an earlier E accepted above X's TxnId, its deps holding X); NONE the rest (at least 0.2);
         * all 0, the default: no gene (see {@code RoundEngine.relations})
         */
        public float relLateBlindDecided = 0f, relLateBlindAccepted = 0f, relEarlyAboveDep = 0f;
        /**
         * (R56) the weights of EARLY_ABOVE_BLIND_DECIDES (C-rr-4b then C-rec-8b: E accepted above X's TxnId without X,
         * then committed after R's quorum awaits it), EARLY_COMMITTED_BLIND (C-rr-3a), BRIDGE (B9: X < Z < L, L
         * witnessing Z and Z X, L not X) and PRIVILEGED_BLIND (B6: L's coordinator's own vote without X); 0 by default
         */
        public float relEarlyAboveBlindDecides = 0f, relEarlyCommittedBlind = 0f, relBridge = 0f, relPrivilegedBlind = 0f;
        /** a focus run's chance (one value 0.6, NONE 0.3, the others 0.1) and the contrast chance between a recovery's keys (B10) */
        public float relFocusChance = 0f, relContrast = 0f;
        /**
         * the relation gene's compilation (R57, R-coverage.md D.3): 2 (the default) = LATE_* values hold X's PreAccept
         * from every recipient until L's PreAccept has QUORUM replies, R starts where X's PreAccept has been, a relation
         * anchor on the partner's coordinator rounds follows its recovery's rounds when the coordinator can no longer
         * reach it, and R's partner is re-resolved by TxnId order once both are issued; 1 = R55-R56's (texts without the
         * token); 3 (R59) = R's anchor on the partner's decision by any flow, live relation holds released before a
         * quiescence start; 4 (R60, the default) = the LATE values and BRIDGE also hold L's Accept from the recipients X's
         * PreAccept has reached until L has decided (an Accept's replies add deps); 5 (R62, not the default) =
         * EARLY_ABOVE_DEP anchors R on E's Commit delivered to one or quorum-minus-one (X enters E's deps only at Commit),
         * R first at E's committed-not-stable replicas, E's decision rounds first outside R's promises
         */
        public int relVersion = 4;
        /** (R59) whether a coordinator a relation gene needs decided (LATE_BLIND_DECIDED's, BRIDGE's L; EARLY_COMMITTED_BLIND's E) does not crash (false: as drawn) */
        public boolean relPartnerNoCrash = false;
        /**
         * (R60) which live relation holds are released before a quiescence start (relVersion 3 on): OLDEST (R59; texts
         * without the token), the oldest of any; OWN_FIRST (the default), first those of the flow the release anchor waits on (its own
         * messages, e.g. L's PreAccept held until L has decided), then the others; OWN_ONLY, only its own, the others (e.g.
         * X's PreAccept held from L's voters) kept through the quiescence start, released by their anchor or when nothing
         * else can happen
         */
        public QuiesceHolds relQuiesceHolds = QuiesceHolds.OWN_FIRST;
        /**
         * the chance a planned recovery R carries a hold (Track A R56; BC's second ingredient; A-control.md "The hold
         * across a recovery"): the rest of its holder's (X's coordinator, or the previous recovery) rounds of one kind,
         * by {@link #holdKindWeights} (PA, AC, CM), or every recipient at {@link #holdAllChance}, are held to each
         * recipient until R's BeginRecovery/BeginInvalidation has reached it (0, the default: none)
         */
        public float holdChance = 0f, holdAllChance = 0.3f;
        public float[] holdKindWeights = { 0.2f, 0.6f, 0.2f };
        /**
         * a hold's release mode (Track A R74; A-control.md "The hold's fetch release and invalidation holders"): MET
         * (R's BeginRecovery/BeginInvalidation reached the recipient) or AFTER_FETCH (the recipient's next fetch of the
         * transaction answered after it was held); the default 1/0 is R56's
         */
        public float[] holdReleaseWeights = { 1f, 0f };
        /** the chance a hold's holder is any flow of X other than R that has sent a BeginInvalidation (Track A R74; 0: none) */
        public float holdInvalidationChance = 0f;
        /** per-parameter laws drawn in every run (see {@link Laws}; null, the default: none) */
        public @javax.annotation.Nullable Laws laws = null;
        /** under {@link CrashLaw#TRIANGULAR}, the smallest first-recovery crash chance a run draws (Track A R50; 0: legacy) */
        public float recCrashLow = 0f;
        /** without a crashed coordinator, the chance of a recovery (competing with the coordinator) */
        public float competingRecoveryChance = 0.3f;
        public float firstRecoveryCrashChance = 0.75f;
        /** see {@link CrashModel} (absent: LEGACY) */
        public CrashModel crashModel = CrashModel.LEGACY;
        /** see {@link CrashLaw} */
        public CrashLaw crashLaw = CrashLaw.TRIANGULAR;
        /** under {@link CrashModel#RUN}, the largest per-transaction crash chance of original coordinators a run draws (from 0) */
        public float coordCrashMax = 0.9f;
        /** under {@link CrashLaw#TRIANGULAR}, the mode of the run's coordinator crash chance */
        public float coordCrashMode = 0.25f;
        /** under {@link CrashLaw#TRIANGULAR}, the smallest per-transaction crash chance of original coordinators a run draws (R49; 0: legacy) */
        public float coordCrashMin = 0f;
        /** under {@link CrashLaw#TRIANGULAR}, the largest crash chance of first recoveries a run draws (from 0) */
        public float recCrashMax = 0.3f;
        /** under {@link CrashLaw#TRIANGULAR}, the mode of the run's first-recovery crash chance */
        public float recCrashMode = 0.02f;
        /** under {@link CrashModel#RUN}, the smallest crash chance of first recoveries a run draws */
        public float recCrashMin = 0.02f;
        /** under {@link CrashModel#RUN}, the relative likelihood of each doubling of the run's first-recovery crash chance (1: log-uniform) */
        public float recCrashPerDoubling = 0.5f;
        /** under {@link CrashModel#RUN}, the mean over runs of the factor by which each successive recovery's crash chance falls */
        public float recoveryCrashDecay = 0.4f;
        /** under {@link CrashModel#RUN}, the largest crash chance per flow */
        public float crashChanceCap = 0.75f;
        public float waitingChance = 0.3f;
        public float[] fateWeights = { 0.7f, 0.15f, 0.15f };
        /** under LEVELS, how a round's late part is delivered (see {@link Late}; text {@code late}, absent: ROUND) */
        public Late late = Late.ROUND;
        /** under {@link Late#SEQUENCE}, the weights of 0, 1 and 2 intermediate segments in a round's delivery sequence */
        public float[] lateLengthWeights = { 0.4f, 0.4f, 0.2f };
        /** under {@link Late#SEQUENCE}, the round events a run is expected to have per planned flow (its horizon, over which segments' slots are spread; measured at the defaults) */
        public float lateHorizonPerFlow = 10f;
        /** see {@link PlaceCoord}; LOW: recoveries placed at X's coordinator only by the X_COORD placement weight, and recovery rounds' cut heads on it at {@link #recoveryCoordHeadWeight} */
        public PlaceCoord placeCoord = PlaceCoord.LEGACY;
        /** under {@link PlaceCoord#LOW}, the cut head weight of X's coordinator (X_COORD, and P_COORD when it is X's coordinator) in recovery rounds */
        public float recoveryCoordHeadWeight = 0.01f;
        /**
         * under {@link Late#SEQUENCE}, a request round's rest that fires once its flow has moved on (the round is not
         * its flow's latest: a superseded remainder, as rule B's) is dropped at this chance (one keyed draw per round;
         * no timeout registered, as rule B's drops), else takes its fate; 0 (legacy): its fate always. Text {@code
         * restSuperseded} (absent: 0)
         */
        public float restSupersededDrop = 0f;
        /**
         * under LEVELS, the chance a cut's rank head is NEITHER_COORD (members that are neither X's original coordinator
         * nor another issued transaction's sharing a key with X), drawn before the other heads (own keyed draw per round
         * and shard), for coordinators' rounds (ballot 0) and for recoveries' rounds; null (legacy): never. Text {@code
         * neitherHeads} (absent: null)
         */
        public float[] neitherHeadChances = null;
        /** under {@link Late#SEQUENCE}: intermediate segments rank the round's held messages as its cut did (its heads first, then its cut seed), not by the mode seed (legacy false). Text {@code seqHeadRank} */
        public boolean seqHeadRank = false;
        /** a recovery round's cut whose head is NEITHER_COORD is exactly a quorum in that shard (its level replaced; legacy false). Text {@code neitherQuorum} */
        public boolean neitherQuorum = false;
        /** see {@link DeadCrash} (text {@code deadCrash quiescent}; absent: IMMEDIATE) */
        public DeadCrash deadCrashAt = DeadCrash.IMMEDIATE;
        /** see {@link Waiter} (text {@code waiter callback}; absent: SHORT) */
        public Waiter waiter = Waiter.SHORT;
        /** see {@link SeqClock} (text {@code seqClock tail}; absent: EVENTS) */
        public SeqClock seqClock = SeqClock.EVENTS;
        /** see {@link SeqFate} (text {@code seqFate total}; absent: RULES) */
        public SeqFate seqFate = SeqFate.RULES;
        /** see {@link Idle} (text {@code idle jump}; absent: TAIL) */
        public Idle idle = Idle.TAIL;
        /** see {@link HomeRuns} (absent: TAIL) */
        public HomeRuns homeRuns = HomeRuns.TAIL;
        /** under {@link HomeRuns#GENES}, the chance each successive scheduled Home run of a transaction is planned */
        public float homeRunChance = 0.8f;
        /** under {@link HomeRuns#GENES}, the ticks over which a scheduled Home run's slot is drawn (uniformly), from its entry's appearance */
        public int homeRunSpread = 20;
        /** under {@link HomeRuns#GENES}, the most scheduled Home runs per transaction */
        public int homeRunMax = 6;
        /** under {@link HomeRuns#GENES}, the chance the tail may run a Home entry of a transaction whose scheduled runs are pending (per pick) */
        public float homeProtocolShare = 0.1f;
        /** recoveries placed by BOTH, X_ONLY, Y_ONLY, NEITHER and the void fallback avoid every coordinator of a transaction sharing a key with X (X_COORD and Y_COORD unchanged; legacy false: only X's coordinator under LOW and the role's Y's). Text {@code placeAway} */
        public boolean placeAwayFromCoords = false;
        /** the chance a Home progress log run picked by the tail may be at a node coordinating a transaction that shares a key with the entry's (a keyed coin per pick; else the pick is among the other nodes' Home entries, if any); 1 (legacy): any node, no coin. Text {@code homeCoord <chance>} */
        public float homeCoordChance = 1f;
        /**
         * under {@link Late#SEQUENCE}, when a round of another flow of the same transaction (e.g. a recovery's, sent
         * later) opens its event, each held request of an earlier round of that transaction to a member of its cut,
         * of fate DELIVER and whose round is still its flow's latest, is delivered before the event's deliveries at
         * this chance (a keyed coin per earlier round and recipient), so that a request is overtaken at its recipient
         * by its transaction's later requests no more often than delivery's age order allows; 0 (legacy): never. Text
         * {@code seqOlderFirst} (absent: 0)
         */
        public float seqOlderFirst = 0f;
        /** the chance that a run has node faults (see {@link FaultGenes}); drawn last, so that without them schedules are unchanged */
        public float faultChance = 0.5f;
        /** the maximum number of node faults a run may draw (each is still subject to the failure budget) */
        public int maxFaults = 3;
        public float healChance = 0.5f;
        public float[] targetWeights = { 0.3f, 0.3f, 0.3f, 0.1f };
        /** the chance that a coordinator fires its LocalExecute timeout as soon as it is registered (see {@link LocalTimeoutGenes}); drawn last, likewise */
        public float localTimeoutChance = 0.3f;
        /**
         * the chance that a run with several transactions has interleaved recoveries (see {@link #interleaveRecoveries}):
         * every transaction recovers, and their first recoveries are drawn in a common interval; drawn last, so that
         * without it schedules are unchanged
         */
        public float crossRecoveryChance = 1f;
        /**
         * the chance that a run draws the parameters it draws its schedule with (see {@link Meta}); drawn first, but only
         * if positive, so that without it schedules are unchanged
         */
        public float metaChance = 0f;
        /** the selection models a meta-randomised run picks from (uniformly) */
        public Meta.SelectionModel[] metaModels = Meta.SelectionModel.values();
        /** the features meta-randomisation leaves as these options have them */
        public java.util.Set<Meta.Feature> metaExclude = java.util.EnumSet.noneOf(Meta.Feature.class);
        /** see {@link Schedule#crashEndsCoordination}; it draws nothing */
        public boolean crashEndsCoordination = true;
        /** the cut levels' weights (in {@link Levels.Level}'s order; FAST only for PreAccept, renormalised otherwise) */
        public float[] cutLevelWeights = { 0.1f, 0.15f, 0.35f, 0.15f, 0.1f, 0.15f };
        /**
         * under LEVELS, PreAccept rounds' first-cut weights, in {@link Levels.Level}'s order including NONE (the sender's
         * local delivery only); null (legacy): {@link #cutLevelWeights} (the user's decision 2026-11-27: steer
         * concurrency by small first cuts)
         */
        public float[] preAcceptCutWeights = { 0.5f, 0.0833f, 0.1944f, 0.0833f, 0.0556f, 0.0833f, 0f };
        /**
         * under LEVELS, metarandomised PreAccept first cuts (the user, 2026-11-25: "if we're visiting fewer medium paths
         * on one config, this is something we can metarandomise"): per run, a keyed draw of a profile with these weights,
         * PRIMARY/HALF/BASE: {@link #preAcceptCutWeights}, the element-wise mean of it and {@link #cutLevelWeights}
         * (NONE 0 on the base side), or {@link #cutLevelWeights}; the drawn weights are the run's (its text form's
         * {@code levelsCuts}, absent for BASE). Default 0.5/0.25/0.25 (levels defaults 4, MA25); null (levels defaults 3 and
         * earlier): {@link #preAcceptCutWeights} in every run
         */
        public float[] preAcceptCutProfileWeights = { 0.5f, 0.25f, 0.25f };
        /**
         * under LEVELS, TxnId skew (Track A's Part 2, 2026-11-26): per run, a keyed draw of a scale among
         * {@link Schedule#TXNID_SKEW_SCALES} (0, 100, 250, 600) with these weights; each node's timestamps (TxnIds and
         * executeAt proposals, the {@code NOW} kind) then carry a keyed offset in [0, scale) of its own, as a coordinator's
         * HLC skew: the logical clock steps 100 per planned TxnId, so a scale above 100 lets TxnId order differ from
         * the order coordinators send their PreAccepts. The scale is the run's (text {@code levelsSkew}). Null (default):
         * no skew
         */
        public float[] txnIdSkewWeights = null;
        /**
         * under LEVELS, slow levels (R-gaps.md G3): per round considered (by {@link #kindActivity}), a keyed level in
         * {@link Levels.Level}'s order (NONE, ONE, FAST_EXCLUDED for PreAccept only, ALL) of awaited recipients outside
         * the cut that its coordinator is told are slow (their soft timer fires) at the round's event; in a run with G3
         * on (see {@link #gapShares}; text {@code slowLevels}). The screened weights 0.7/0.1/0.15/0.05 with the levels
         * above NONE scaled by 1/0.85, as the activity they are gated by became 0.85 times as likely (R-simplify.md O2)
         */
        public float[] slowLevelWeights = { 0.647f, 0.118f, 0.176f, 0.059f };
        /**
         * under LEVELS, coordinator timeouts counted in round events (R-gaps.md G6): per round, a keyed class (TAIL,
         * EVENTS) for the requests its fate drops: TAIL leaves their awaited replies to the liveness tail; EVENTS times
         * them out 1 to {@code RoundEngine.HEAL_EVENTS} round events after the round's event; in a run with G6 on (see
         * {@link #gapShares}; text {@code timeoutDelays}), else always TAIL
         */
        public float[] timeoutDelayWeights = { 0.5f, 0.5f };
        /**
         * under LEVELLED replies, reply fates (R-gaps.md G1): per round, a keyed fate (DELIVER, DROP) for the replies
         * its coordinator does not hear at once: DELIVER holds them pending (as without the weights), DROP loses them
         * (the replica processed the request; its sender times out); in a run with G1 on (see {@link #gapShares}; text
         * {@code replyFates}), else DELIVER
         */
        public float[] replyFateWeights = { 0.85f, 0.15f };
        /**
         * the gap mechanisms (R-gaps.md) as per-run shares (the user's decision, 2026-11-27): the chance that a run has
         * each on, in the order G3 (slow levels, {@link #slowLevelWeights}), G5 (another transaction's coordinator as a
         * cut head, {@link #cutHeadYCoordWeights}), G1 (reply fates, {@link #replyFateWeights}), G6 (timeouts in round
         * events, {@link #timeoutDelayWeights}); drawn independently per run, keyed by its levels seed, and written in
         * its text as the weights' presence. At 0.5 each, all four are on in 1/16 of runs, none in 1/16
         */
        public float[] gapShares = { 0.5f, 0.5f, 0.5f, 0.5f };
        /** under LEVELS: false (legacy), a round event's catch-up tops up the pending messages of every earlier round; true, only those of rounds of its own transaction (rounds of no transaction as before) */
        public boolean levelsCatchUpOwn = false;
        /**
         * under LEVELS (round events open at keyed uniform positions among the queued ones, and a crash at a slot its flow
         * never sends fires at the flow's last round once nothing of its rounds is in flight: the legacy FIFO order, the
         * crash at the send and dead crashes were retired in Track A's cleanup pass), a flow's crash at slot k comes after round k is
         * sent (its requests go out), once the flow has heard a drawn reply level of it (in {@link Levels.Level}'s order:
         * NONE, at the send; ONE; QUORUM_1; QUORUM; FAST, PreAccept only; ALL; voids renormalised away), keyed by the
         * flow's label (explicit: {@code crashReply <label> <level>}), or, if earlier, as it sends any later round (which
         * is lost), or once nothing of round k is in flight
         */
        public float[] crashReplyWeights = { 0.1f, 0.1f, 0.1f, 0.4f, 0.1f, 0.2f };
        /**
         * under LEVELS, the weights of the active modes (in {@link Mode}'s order after NONE: COMPOSE, CATCH_UP, BOTH, DRAIN)
         * of a round that is active by {@link #kindActivity} (R-simplify.md O2: NONE is decided once, there; the law
         * equals the former two-step one, activity a x 0.85 and the five weights 0.15/0.2/0.2/0.4/0.05)
         */
        public float[] modeWeights = { 0.2f, 0.2f, 0.4f, 0.05f };
        /** under LEVELS, the chance a round is active (its mode drawn from {@link #modeWeights}) rather than NONE, by its kind (in {@link Levels.RoundKind}'s order) */
        public float[] kindActivity = { 0.68f, 0.51f, 0.425f, 0.255f, 0.85f, 0.1275f };
        /**
         * under LEVELS, the catch-up levels' weights (in {@link Levels.Level}'s order: NONE, ONE, QUORUM_1, QUORUM,
         * SUSPECT_FAST, FAST, ALL) by the earlier round's kind: PreAccept; Accept and a recovery's first round;
         * Commit, Stable and Apply; auxiliary rounds (R-interleaving.md section 10)
         */
        public float[] catchUpPreAccept = { 0.25f, 0.1f, 0.1f, 0.15f, 0.15f, 0.2f, 0.05f };
        public float[] catchUpAccept = { 0.3f, 0.15f, 0.2f, 0.3f, 0f, 0f, 0.05f };
        public float[] catchUpCommit = { 0.35f, 0.2f, 0.15f, 0.25f, 0f, 0f, 0.05f };
        public float[] catchUpAux = { 0.5f, 0.45f, 0f, 0f, 0f, 0f, 0.05f };
        /** under LEVELS, the chance a catch-up delivery is placed before the round rather than with it */
        public float placeBeforeChance = 0.4f;
        /** under LEVELS, the compositions' inside levels' weights (in {@link Levels.Level}'s order; renormalised where void) */
        public float[] insideLevelWeights = { 0.3f, 0.2f, 0.15f, 0.05f, 0.05f, 0f, 0.1f, 0.15f };
        /**
         * under LEVELS, the chance a recovery's (or invalidation's) first BeginRecovery or BeginInvalidation gets the
         * suspect feature (R-interleaving.md 4.5), keyed by the flow's label
         */
        public float suspectChance = 0.35f;
        /** under LEVELS, the suspect feature's variants' weights per shard (in {@link Levels.Level}'s order; renormalised where void) */
        public float[] suspectWeights = { 0.4f, 0.15f, 0.1f, 0.15f, 0.2f };
        /**
         * under anchors, the recoveries' anchor weights (R's section 10), in {@code RoundEngine.RECOVERY_ANCHORS}' order:
         * X/PA sent; X/PA delivered SUSPECT_FAST, FAST, ONE, QUORUM; X/PA replies QUORUM; X/AC delivered ONE, QUORUM-1;
         * X/CM delivered ONE, QUORUM-1; X/AP delivered ONE
         */
        public float[] recoveryAnchorWeights = { 0.05f, 0.2f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.05f, 0.15f, 0.1f, 0.05f };
        /**
         * under anchors, the node faults' anchor weights, over the recoveries' anchors ({@code RoundEngine.RECOVERY_ANCHORS}'
         * order); they were {@link #recoveryAnchorWeights} until R-simplify.md P9, whose values they default to (a
         * schedule without a {@code faultAnchors} line uses its recoveries' weights)
         */
        public float[] faultAnchorWeights = { 0.05f, 0.2f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.05f, 0.15f, 0.1f, 0.05f };
        /**
         * the weights of the anchors on another transaction's recovery rounds ({@code RoundEngine.OTHER_ANCHORS}: Y/AC
         * delivered ONE, QUORUM-1; Y/CM delivered ONE); uniform, as they were drawn before R-simplify.md P9 named them
         */
        public float[] otherAnchorWeights = { 1, 1, 1 };
        /** under anchors, the coordinators' anchor weights on an earlier transaction X: X/PA sent; delivered ONE, QUORUM-1, FAST; X/CM delivered ONE; X complete; and, only if a seventh weight is given, X/PA delivered QUORUM (a slow quorum knows X before Y starts: the medium path's condition) */
        public float[] coordinatorAnchorWeights = { 0.6f, 0.25f, 0.05f, 0.05f, 0.03f, 0.02f };
        /**
         * metarandomised coordinator anchors: per run, a keyed draw with this chance makes the run's coordinator anchor
         * weights {@link #coordinatorAnchorProfileWeights} (materialised in its text form's {@code anchors}); default 0.25
         * (levels defaults 4, MA25); 0 (levels defaults 3 and earlier): {@link #coordinatorAnchorWeights} in every run
         */
        public float coordinatorAnchorProfileChance = 0.25f;
        /** the alternative coordinator anchor weights of {@link #coordinatorAnchorProfileChance} (default: "sent" 0.4, the seventh, X's PreAccept delivered QUORUM, 0.2) */
        public float[] coordinatorAnchorProfileWeights = { 0.4f, 0.25f, 0.05f, 0.05f, 0.03f, 0.02f, 0.2f };
        /** under anchors, the chance an anchor's level must be met in every shard rather than in some shard */
        public float anchorAllChance = 0.5f;
        /**
         * under LEVELS, the review round's rules (R-interleaving.md 14.6; text {@code levelsRules}, printed only when a
         * value differs from these defaults; their legacy alternatives were retired in Track A's cleanup pass,
         * 2026-11-26): a waiter is a flow still running whose latest round is short of its quorum or reply level, with
         * anchors served first; inside levels undefined for a pair are dropped and the rest renormalised; an anchor
         * whose round can never be sent falls back as soon as that is known; cut and reply levels met by the sender
         * alone reach or hear one other (R 14.5.1); releases of pending messages no waiter needs come only when the
         * positions tail has nothing to do (rule C); the arranged dissent has reservations (rule E). Here: a
         * coordinator's anchor is on an earlier transaction sharing a key with its own, but on an unrelated one at this
         * chance
         */
        public float anchorUnrelatedChance = 0.1f;
        /** a recovery's anchor is on another transaction's recovery rounds (Y/AC+, Y/CM+; R-interleaving.md 15) at this chance (0: legacy, never) */
        public float anchorOtherChance = 0.1f;
        /**
         * a recovery's anchor is on another transaction Y's coordinator rounds at this chance (0: off; the 2026-12-01
         * plan's "planned recoveries from partial knowledge": X's recovery starts while a transaction sharing a key is
         * mid-flight, e.g. pre-accepted but not committed), its point by {@link #otherCoordAnchorWeights}; Y among the
         * other transactions sharing a key with X (void, falling to the own draw, if none); text {@code
         * otherCoordAnchors <chance> <weights>}
         */
        public float anchorOtherCoordChance = 0.0f;
        /**
         * a transaction's later planned recovery (index 2 on) starts at the node of the recovery before it (once that one
         * has started, at a node now reachable) at this chance, a keyed coin per flow, as a progress log retries at its
         * own node; else its placement as usual (0: off; text {@code recSameNode <chance>})
         */
        public float recSameNodeChance = 0.0f;
        /** the weights of the anchors on another transaction's coordinator rounds ({@code RoundEngine.OTHER_COORD_ANCHORS}: Y/PA sent; Y/PA delivered ONE, QUORUM; Y/PA replies QUORUM; Y/AC delivered ONE) */
        public float[] otherCoordAnchorWeights = { 1, 1, 1, 1, 1 };
        /**
         * a recovery's BEGIN cut head roles on another transaction Y's state (R-interleaving.md 15, addition 2), drawn
         * among present roles beside ANY (the rest): ACCEPTED(Y, b>0) &amp; VOTED(X) &amp; !DECIDED(X), and DECIDED(Y) &amp;
         * !DECIDED(X) (null or zeros: legacy, no head)
         */
        public float[] recoveryYHeadWeights = { 0.1f, 0.1f };
        /**
         * a cut's rank head roles (R-interleaving.md 3.4, 10), drawn per round and shard among present roles: ANY,
         * ELECTOR, NON_ELECTOR, X_COORD, P_COORD, WITNESS(latest P), !WITNESS(latest P) (null: legacy, keyed order only)
         */
        public float[] cutHeadWeights = { 0.5f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.1f };
        /** the cut heads' weights in a run with G5 on (see {@link #gapShares}): {@link #cutHeadWeights} with an eighth head, Y_COORD (the screened weights) */
        public float[] cutHeadYCoordWeights = { 0.45f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.1f, 0.05f };
        /** a catch-up top-up's rank head roles, drawn alike: ANY, X_COORD, Y_COORD (ELECTOR is forced at elector levels; null: legacy) */
        public float[] catchUpHeadWeights = { 0.6f, 0.2f, 0.2f };
        /**
         * superseded remainders (R 14.3 rule B; the user's decision 2026-11-26): LINGER/DROP/DELIVER for requests of
         * PreAccept, Accept, BEGIN and aux rounds; for Commit, Stable and Apply requests; for replies (null: legacy,
         * the catch-up levels of current rounds)
         */
        public float[] supersededWeights = { 0.45f, 0.35f, 0.2f, 0.65f, 0.15f, 0.2f, 0.4f, 0.4f, 0.2f };
        /** when a suspect recovery of X is planned, the chance an X PreAccept to an elector whose fate is DROP or FAIL waits instead (R 14.5.2; the user's decision; 0: legacy) */
        public float suspectDeliverChance = 0.75f;
        /*
         * (witnessing under LEVELS, R-interleaving.md 16: an anchored coordinator does not wait to see X, and the arranged
         * dissent's electors get a MaxConflicts above X's TxnId directly; the legacy seeXWait and laterCoordinatorHeads
         * were retired in Track A's cleanup pass)
         */
        /** the chance a pair of transactions sharing a shard has timestamp genes at Y's PreAccept: per shared replica, Y's proposal above X's TxnId, X's above Y's, or natural, by MaxConflicts injection */
        public float pairTimestampChance = 0f;
        /** the per-replica weights HIGHER (Y above X) / LOWER (X above Y) / NATURAL of a pair's timestamp genes */
        public float[] pairTimestampWeights = { 0.35f, 0.35f, 0.3f };
        /** under LEVELS, the chance a run's replies are IMMEDIATE rather than LEVELLED */
        public float replyImmediateChance = 0.3f;
        /** under LEVELLED replies, a round's own reply level weights (in {@link Levels.Level}'s order; FAST only for PreAccept) */
        public float[] replyLevelWeights = { 0f, 0.05f, 0.1f, 0.55f, 0.1f, 0.2f };
        /** under LEVELLED replies, the reply catch-up levels' weights (in {@link Levels.Level}'s order) */
        public float[] replyCatchUpWeights = { 0.4f, 0.15f, 0f, 0.3f, 0f, 0.15f };
        /** see {@link Schedule#sources}; under SORTER its seed is drawn last */
        public SourceChoice sources = SourceChoice.IMPLEMENTATION;
        /**
         * under {@link SourceChoice#SORTER}, the rank heads' weights (renormalised over the roles some candidate has), in
         * the order of {@link Roles#FETCH_SOURCES}, READ_SOURCES, AWAIT_SOURCES: fetches DECIDED, VOTED_UNDECIDED, ACCEPTED_OLDER, UNVOTED, ANY; reads
         * X_COORD, STABLE, UNSTABLE, ANY; recovery awaits DECIDED, UNDECIDED, ANY (R-interleaving.md section 10)
         */
        public float[] fetchSourceWeights = { 0.3f, 0.25f, 0.15f, 0.15f, 0.15f };
        public float[] readSourceWeights = { 0.25f, 0.25f, 0.25f, 0.25f };
        public float[] awaitSourceWeights = { 0.34f, 0.33f, 0.33f };
        /** the chance that a run gives unplanned flows genes as they appear (see {@link Schedule#unplannedSeed}); drawn last, so that without it schedules are unchanged */
        public float unplannedChance = 1f;
        /** the chance that a run schedules progress log runs (see {@link Schedule#progressLogSeed}); drawn last, so that without it schedules are unchanged */
        public float progressLogChance = 0f;
        /*
         * Placement and entry-point parameters, and the Invalidate scope; see Placement, Entry.
         * Defaults are set from protocol plausibility, not tuned to faults (see plans/tracks/A-control.md).
         */
        /**
         * the relative weights of the roles Y_COORD, BOTH, X_ONLY, Y_ONLY, NEITHER, X_COORD (in {@link Roles#PLACEMENT}'s
         * order; X_COORD, X's original coordinator, only under {@link PlaceCoord#LOW}, which excludes it from the others);
         * a run with one transaction uses only X_ONLY's and NEITHER's. NEITHER is rare: a node that took part in nothing
         * for X knows it only transitively
         */
        public float[] placeWeights = { 1, 1, 1, 1, 0.05f, 0.05f };
        /**
         * the entry-point distributions of a directly started recovery (R-simplify.md O8), one row of four (in
         * {@link Entry}'s order: RECOVER, PREPARE, INVALIDATE, MAYBE_RECOVER) per {@link StartKnowledge} of the start
         * node (WITNESS, UNSEEN, NEITHER). A witness knows X's definition, so mostly recovers it; a node that has not
         * witnessed X but has witnessed Y (or is Y's coordinator), or one placed at NEITHER, knows X at most as a
         * dependency, without its definition: leaning towards Invalidate
         */
        public float[] entryWeights = { 0.6f, 0.15f, 0.15f, 0.1f,   0.15f, 0.2f, 0.6f, 0.05f,   0.15f, 0.2f, 0.6f, 0.05f };
        /** the weight of X's home shard relative to each other shard of X's (1: uniform) */
        public float invalidateHomeWeight = 1f;
        /**
         * under the fetch gate, the chance that an offered Waiting fetch runs, by X's phase in the director's view
         * ({@link FetchPhase}'s order: no decision sent, a decision in flight before Stable, Stable in flight,
         * disseminated): very low before Stable, as such fetches are legitimate but rare; certain once disseminated
         */
        public float[] fetchChances = { 0.05f, 0.05f, 0.3f, 1f };
        /**
         * the weights of a planned Waiting fetch's anchor phase ({@link FetchPhase}'s order, see
         * {@code RoundEngine.fetchAnchor}); they were {@link #fetchChances} until R-simplify.md P9 split the two
         * meanings, whose values they default to (a schedule without a {@code fetchAnchors} line uses its fetch chances,
         * or these defaults)
         */
        public float[] fetchPhaseWeights = { 0.05f, 0.05f, 0.3f, 1f };
        /*
         * Chances that were hard-coded until Track R's review (proposal 10), named at their values then. A chance of 1/2
         * that was a coin ({@code nextBoolean}) is drawn as a coin at 1/2 and by {@code decide} otherwise (see {@link #coin}),
         * and uniform weights are drawn as the uniform picks were (see {@link #index}), so that the defaults leave
         * schedules unchanged. Set any of them by name with {@code -schedule-params} (see {@link #set}).
         */
        /** the chance a node fault is placed at a slot's late part (rather than its early part) */
        public float faultLateChance = 0.5f;
        /** the weights of the recovery (first, second) a fault targeting a recovery concerns */
        public float[] faultRecoveryWeights = { 1, 1 };
        /** the weights of a run's number of faults (1, 2, ...); null for uniform over 1 to {@link #maxFaults} */
        public @javax.annotation.Nullable float[] faultCountWeights;
        /** Meta's GROUPS model: the chance each group is on; and the chance each shape keeps a weight under SHAPES */
        public float metaGroupChance = 0.5f;
        /**
         * in the liveness tail, the chance the benign liveness action is taken rather than releasing a throttled message,
         * when both are possible (a coin at 1/2, as before it was a parameter); copied to {@link Schedule#tailActionChance}
         */
        public float tailActionChance = 0.5f;
        /**
         * the chance that a flow's crash also takes its node down (see {@link FlowGenes#crashNode}), healing with
         * {@link #healChance}; 0 (legacy): a crash ends the flow's coordination and the node keeps answering as a replica.
         * Drawn last, only if positive
         */
        public float crashNodeChance = 0.1f;
        /**
         * the chance that a round has genes per shard (see {@link RoundGenes#shards}: RoundEngine#shardGenes, keyed by
         * the round)
         */
        public float perShardChance = 0.5f;
        /** under SCHEDULE: the weights of a coordinator's role (REPLICA, NON_REPLICA, Y_COORD; see {@link Roles#COORDINATOR}) */
        public float[] coordinatorRoleWeights = { 0.6f, 0.2f, 0.2f };
        /** under SCHEDULE: the chance a transaction has injected votes (the scenario's {@code -votes}), the weights of their count (one, two, many), and of each vote's role (see {@link ScheduleConfig.VoteRole}) */
        public float voteChance = 0f;
        public float[] voteCountWeights = { 0.45f, 0.35f, 0.2f };
        public float[] voteRoleWeights = { 1, 1, 1, 1, 1 };
        /** under SCHEDULE: the chance the reject chance is drawn (else 0), and its maximum (as {@code Genome.VoteGenes}) */
        public float voteRejectDrawChance = 0.2f, voteMaxRejectChance = 0.5f;
        /** under SCHEDULE: the chance a shard's electorate gene shrinks it (the scenario's {@code -electorates}), the weights of its excess over the minimum size, and the number of genes (shard i takes gene i modulo) */
        public float electorateChance = 0f;
        public float[] electorateExcessWeights = { 1, 1, 1 };
        public int electorateGenes = 8;
        /**
         * the ELECTORATE mutation's choice of gene (Track A gen-6 fix of R54's finding): ANY (generation 5), one of all
         * {@link #electorateGenes}, most of which no shard of the run reads; READ (generation 6), one of the entries the
         * run's touched shards read ({@link Schedule#electorateEntriesRead}, set by the genome; ANY's if unset)
         */
        public ElectorateEdit electorateEdit = ElectorateEdit.ANY;

        /** parameter names accepted for others (the vocabulary pass, R-simplify.md section 4): new name to field */

        /**
         * the vocabulary each weight vector indexes (R-simplify.md P4, P5): such a vector may also be written by name,
         * {@code <level or role>:<weight>/...} (the use's tokens or the canonical names), the members not named 0
         */
        static final java.util.Map<String, Vocabulary> VECTOR_VOCABULARY = vectorVocabulary();

        private static java.util.Map<String, Vocabulary> vectorVocabulary()
        {
            java.util.Map<String, Vocabulary> m = new java.util.HashMap<>();
            for (String f : new String[] { "cutLevelWeights", "preAcceptCutWeights" }) m.put(f, Levels.CUT);
            for (String f : new String[] { "catchUpPreAccept", "catchUpAccept", "catchUpCommit", "catchUpAux" }) m.put(f, Levels.REACH);
            m.put("insideLevelWeights", Levels.INSIDE);
            for (String f : new String[] { "replyLevelWeights", "replyCatchUpWeights", "crashReplyWeights" }) m.put(f, Levels.REPLY);
            m.put("slowLevelWeights", Levels.SLOW);
            m.put("suspectWeights", Levels.INFERENCE);
            m.put("cutHeadWeights", Roles.CUT_HEADS);
            m.put("catchUpHeadWeights", Roles.CATCH_UP_HEADS);
            m.put("placeWeights", Roles.PLACEMENT);
            m.put("targetWeights", Roles.FAULT_TARGETS);
            m.put("coordinatorRoleWeights", Roles.COORDINATOR);
            m.put("voteRoleWeights", Roles.VOTES);
            m.put("fetchSourceWeights", Roles.FETCH_SOURCES);
            m.put("readSourceWeights", Roles.READ_SOURCES);
            m.put("awaitSourceWeights", Roles.AWAIT_SOURCES);
            for (String f : new String[] { "recoveryAnchorWeights", "faultAnchorWeights" }) m.put(f, RoundEngine.RECOVERY_ANCHORS);
            for (String f : new String[] { "coordinatorAnchorWeights", "coordinatorAnchorProfileWeights" }) m.put(f, RoundEngine.COORDINATOR_ANCHORS);
            m.put("otherAnchorWeights", RoundEngine.OTHER_ANCHORS);
            m.put("otherCoordAnchorWeights", RoundEngine.OTHER_COORD_ANCHORS);
            m.put("fetchPhaseWeights", RoundEngine.FETCH_ANCHORS);
            m.put("holdKindWeights", Relations.HOLD_KINDS);
            return m;
        }

        /**
         * @return the weights written by name ({@code QUORUM:0.35/ALL:0.1}): as long as the current vector (or the whole
         *         vocabulary if none), longer if a later member is named; the members not named 0
         */
        static float[] namedWeights(String field, String value, @javax.annotation.Nullable float[] current)
        {
            Vocabulary vocabulary = VECTOR_VOCABULARY.get(field);
            if (vocabulary == null) throw new IllegalArgumentException(field + " has no named members; give its weights in order");
            int size = vocabulary.size();
            java.util.Map<Integer, Float> named = new java.util.TreeMap<>();
            int length = current == null ? size : current.length;
            for (String part : value.split("/"))
            {
                int colon = part.lastIndexOf(':');
                if (colon < 0) throw new IllegalArgumentException("expected <name>:<weight> in " + field + ": " + part);
                String token = part.substring(0, colon);
                int i = vocabulary.indexOf(token);
                named.put(i, Float.parseFloat(part.substring(colon + 1)));
                length = Math.max(length, i + 1);
            }
            float[] weights = new float[length];
            named.forEach((i, w) -> weights[i] = w);
            return weights;
        }

        /**
         * Set fields of these options by name: {@code name=value[,name=value...]}, arrays as values separated by
         * {@code /} (the {@code -schedule-params} option), or by name for the vectors of {@link #VECTOR_VOCABULARY}.
         * Any public field of a primitive or float array type may be set.
         */
        /**
         * @return the defaults of {@code generation} ({@link #GENERATION} or {@link #LEGACY_GENERATION}; any other is
         *         rejected as retired)
         */
        public static Options defaults(int generation)
        {
            if (generation == LEGACY_GENERATION) return new Options();
            if (generation != GENERATION) throw new IllegalArgumentException("generation " + generation + ": " + RETIRED);
            return new Options().set(GEN6);
        }

        public Options set(String params)
        {
            for (String entry : params.split(","))
            {
                if (entry.isEmpty()) continue;
                int eq = entry.indexOf('=');
                if (eq < 0) throw new IllegalArgumentException("expected name=value: " + entry);
                String name = entry.substring(0, eq), value = entry.substring(eq + 1);
                try
                {
                    java.lang.reflect.Field field = Options.class.getField(name);
                    Class<?> type = field.getType();
                    if (type == float.class) field.setFloat(this, Float.parseFloat(value));
                    else if (type == double.class) field.setDouble(this, Double.parseDouble(value));
                    else if (type == int.class) field.setInt(this, Integer.parseInt(value));
                    else if (type == boolean.class) field.setBoolean(this, Boolean.parseBoolean(value));
                    else if (type == float[].class) field.set(this, value.equals("null") ? null : value.contains(":") ? namedWeights(name, value, (float[]) field.get(this)) : parseFloats(value.replace('/', ',')));
                    else if (type.isEnum()) field.set(this, enumValue(type, value));
                    else if (type == Laws.class) field.set(this, value.equals("null") ? null : Laws.parse(value));
                    else throw new IllegalArgumentException("cannot set " + name + " of type " + type.getSimpleName());
                }
                catch (NoSuchFieldException | IllegalAccessException e)
                {
                    throw new IllegalArgumentException("no such schedule parameter: " + name, e);
                }
            }
            return this;
        }



        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static Object enumValue(Class<?> type, String value)
        {
            return Enum.valueOf((Class) type, value.toUpperCase());
        }

        /** @return a copy of these options (arrays included) */
        public Options copy()
        {
            Options copy = new Options();
            copy.coordinatorCrashChance = coordinatorCrashChance;
            copy.secondRecoveryChance = secondRecoveryChance;
            copy.competingRecoveryChance = competingRecoveryChance;
            copy.firstRecoveryCrashChance = firstRecoveryCrashChance;
            copy.waitingChance = waitingChance;
            copy.fateWeights = fateWeights.clone();
            copy.late = late;
            copy.lateLengthWeights = lateLengthWeights.clone();
            copy.lateHorizonPerFlow = lateHorizonPerFlow;
            copy.placeCoord = placeCoord;
            copy.recoveryCoordHeadWeight = recoveryCoordHeadWeight;
            copy.restSupersededDrop = restSupersededDrop;
            copy.neitherHeadChances = neitherHeadChances == null ? null : neitherHeadChances.clone();
            copy.seqHeadRank = seqHeadRank;
            copy.neitherQuorum = neitherQuorum;
            copy.deadCrashAt = deadCrashAt;
            copy.waiter = waiter;
            copy.seqClock = seqClock;
            copy.seqFate = seqFate;
            copy.idle = idle;
            copy.homeRuns = homeRuns;
            copy.homeRunChance = homeRunChance;
            copy.homeRunSpread = homeRunSpread;
            copy.homeRunMax = homeRunMax;
            copy.homeProtocolShare = homeProtocolShare;
            copy.crashModel = crashModel;
            copy.coordCrashMax = coordCrashMax;
            copy.crashLaw = crashLaw;
            copy.coordCrashMode = coordCrashMode;
            copy.coordCrashMin = coordCrashMin;
            copy.recCrashMax = recCrashMax;
            copy.recCrashMode = recCrashMode;
            copy.recCrashMin = recCrashMin;
            copy.recCrashPerDoubling = recCrashPerDoubling;
            copy.recoveryCrashDecay = recoveryCrashDecay;
            copy.crossCrash = crossCrash;
            copy.recCrashSuccessorOnly = recCrashSuccessorOnly;
            copy.handoffCrashChance = handoffCrashChance;
            copy.fateSharedShare = fateSharedShare;
            copy.fateFinalShare = fateFinalShare;
            copy.fateSplitShare = fateSplitShare;
            copy.relLateBlindDecided = relLateBlindDecided; copy.relLateBlindAccepted = relLateBlindAccepted; copy.relEarlyAboveDep = relEarlyAboveDep;
            copy.relFocusChance = relFocusChance; copy.relContrast = relContrast; copy.relVersion = relVersion; copy.relPartnerNoCrash = relPartnerNoCrash; copy.relQuiesceHolds = relQuiesceHolds;
            copy.relEarlyAboveBlindDecides = relEarlyAboveBlindDecides; copy.relEarlyCommittedBlind = relEarlyCommittedBlind; copy.relBridge = relBridge; copy.relPrivilegedBlind = relPrivilegedBlind;
            copy.holdChance = holdChance; copy.holdAllChance = holdAllChance; copy.holdKindWeights = holdKindWeights.clone();
            copy.holdReleaseWeights = holdReleaseWeights.clone(); copy.holdInvalidationChance = holdInvalidationChance;
            copy.laws = laws;
            copy.recCrashLow = recCrashLow;
            copy.crashChanceCap = crashChanceCap;
            copy.placeAwayFromCoords = placeAwayFromCoords;
            copy.homeCoordChance = homeCoordChance;
            copy.seqOlderFirst = seqOlderFirst;
            copy.faultChance = faultChance;
            copy.maxFaults = maxFaults;
            copy.healChance = healChance;
            copy.targetWeights = targetWeights.clone();
            copy.localTimeoutChance = localTimeoutChance;
            copy.crossRecoveryChance = crossRecoveryChance;
            copy.metaChance = metaChance;
            copy.metaModels = metaModels.clone();
            copy.metaExclude = metaExclude.isEmpty() ? java.util.EnumSet.noneOf(Meta.Feature.class) : java.util.EnumSet.copyOf(metaExclude);
            copy.crashEndsCoordination = crashEndsCoordination;
            copy.placeWeights = placeWeights.clone();
            copy.entryWeights = entryWeights.clone();
            copy.invalidateHomeWeight = invalidateHomeWeight;
            copy.fetchChances = fetchChances.clone();
            copy.fetchPhaseWeights = fetchPhaseWeights.clone();
            copy.unplannedChance = unplannedChance;
            copy.progressLogChance = progressLogChance;
            copy.faultLateChance = faultLateChance;
            copy.faultRecoveryWeights = faultRecoveryWeights.clone();
            copy.faultCountWeights = faultCountWeights == null ? null : faultCountWeights.clone();
            copy.metaGroupChance = metaGroupChance;
            copy.tailActionChance = tailActionChance;
            copy.crashNodeChance = crashNodeChance;
            copy.perShardChance = perShardChance;
            copy.coordinatorRoleWeights = coordinatorRoleWeights.clone();
            copy.voteChance = voteChance;
            copy.voteCountWeights = voteCountWeights.clone();
            copy.voteRoleWeights = voteRoleWeights.clone();
            copy.voteRejectDrawChance = voteRejectDrawChance;
            copy.voteMaxRejectChance = voteMaxRejectChance;
            copy.electorateChance = electorateChance;
            copy.electorateExcessWeights = electorateExcessWeights.clone();
            copy.electorateGenes = electorateGenes;
            copy.electorateEdit = electorateEdit;
            // (the interleaving model's and the sorter's options, so that meta-randomised schedules keep them)
            copy.placeBeforeChance = placeBeforeChance;
            copy.suspectChance = suspectChance;
            copy.anchorAllChance = anchorAllChance;
            copy.anchorUnrelatedChance = anchorUnrelatedChance;
            copy.anchorOtherChance = anchorOtherChance;
            copy.anchorOtherCoordChance = anchorOtherCoordChance;
            copy.recSameNodeChance = recSameNodeChance;
            copy.otherCoordAnchorWeights = otherCoordAnchorWeights.clone();
            copy.recoveryYHeadWeights = recoveryYHeadWeights == null ? null : recoveryYHeadWeights.clone();
            copy.cutHeadWeights = cutHeadWeights == null ? null : cutHeadWeights.clone();
            copy.catchUpHeadWeights = catchUpHeadWeights == null ? null : catchUpHeadWeights.clone();
            copy.supersededWeights = supersededWeights == null ? null : supersededWeights.clone();
            copy.suspectDeliverChance = suspectDeliverChance;
            copy.pairTimestampChance = pairTimestampChance;
            copy.pairTimestampWeights = pairTimestampWeights == null ? null : pairTimestampWeights.clone();
            copy.replyImmediateChance = replyImmediateChance;
            copy.sources = sources;
            copy.cutLevelWeights = cutLevelWeights.clone();
            copy.preAcceptCutWeights = preAcceptCutWeights == null ? null : preAcceptCutWeights.clone();
            copy.preAcceptCutProfileWeights = preAcceptCutProfileWeights == null ? null : preAcceptCutProfileWeights.clone();
            copy.txnIdSkewWeights = txnIdSkewWeights == null ? null : txnIdSkewWeights.clone();
            copy.slowLevelWeights = slowLevelWeights == null ? null : slowLevelWeights.clone();
            copy.timeoutDelayWeights = timeoutDelayWeights == null ? null : timeoutDelayWeights.clone();
            copy.replyFateWeights = replyFateWeights == null ? null : replyFateWeights.clone();
            copy.gapShares = gapShares.clone();
            copy.cutHeadYCoordWeights = cutHeadYCoordWeights.clone();
            copy.levelsCatchUpOwn = levelsCatchUpOwn;
            copy.crashReplyWeights = crashReplyWeights == null ? null : crashReplyWeights.clone();
            copy.modeWeights = modeWeights.clone();
            copy.kindActivity = kindActivity.clone();
            copy.catchUpPreAccept = catchUpPreAccept.clone();
            copy.catchUpAccept = catchUpAccept.clone();
            copy.catchUpCommit = catchUpCommit.clone();
            copy.catchUpAux = catchUpAux.clone();
            copy.insideLevelWeights = insideLevelWeights.clone();
            copy.suspectWeights = suspectWeights.clone();
            copy.recoveryAnchorWeights = recoveryAnchorWeights.clone();
            copy.faultAnchorWeights = faultAnchorWeights.clone();
            copy.otherAnchorWeights = otherAnchorWeights.clone();
            copy.coordinatorAnchorWeights = coordinatorAnchorWeights.clone();
            copy.coordinatorAnchorProfileChance = coordinatorAnchorProfileChance;
            copy.coordinatorAnchorProfileWeights = coordinatorAnchorProfileWeights == null ? null : coordinatorAnchorProfileWeights.clone();
            copy.replyLevelWeights = replyLevelWeights.clone();
            copy.replyCatchUpWeights = replyCatchUpWeights.clone();
            copy.fetchSourceWeights = fetchSourceWeights.clone();
            copy.readSourceWeights = readSourceWeights.clone();
            copy.awaitSourceWeights = awaitSourceWeights.clone();
            return copy;
        }
    }


    /** if non-null, the parameters the schedule was drawn with (see {@link Meta}), which its mutations also use */
    public @javax.annotation.Nullable Meta meta;

    /** (text {@code laws}) if non-null, the values the run drew by its {@link Options#laws} ({@code name=value,...}), which its mutations also use */
    public @javax.annotation.Nullable String lawsDrawn;

    /** @return the options the schedule was drawn with: its {@link #meta}'s, if any, else {@code base}, with its {@link #lawsDrawn} */
    public Options options(Options base)
    {
        Options options = meta == null ? base : meta.options;
        return lawsDrawn == null ? options : options.copy().set(lawsDrawn);
    }


    /** a chance that was a coin: drawn as a coin at 1/2, so that the default draws as before, and by {@code decide} otherwise */
    static boolean coin(RandomSource random, float chance)
    {
        return chance == 0.5f ? random.nextBoolean() : random.decide(chance);
    }

    static boolean uniform(float[] weights)
    {
        for (float w : weights) if (w != weights[0]) return false;
        return true;
    }

    /** an index by weight: drawn as a uniform pick ({@code nextInt}) if the weights are all equal, as before they were parameters, else by weight */
    static int index(RandomSource random, float[] weights)
    {
        if (uniform(weights)) return random.nextInt(weights.length);
        float total = 0;
        for (float w : weights) total += w;
        float r = random.nextFloat() * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) return i;
        }
        return weights.length - 1;
    }

    public final List<FlowGenes> flows = new ArrayList<>();
    /**
     * whether a crashed original coordinator's coordination ends at its node (else the node still answers that it is
     * coordinating, as before; written to the text form as {@code crashEndsCoordination}, absent meaning false)
     */
    public boolean crashEndsCoordination;
    /**
     * who chooses the sources of reads, fetches and recovery awaits (see {@link SourceChoice}), and under SORTER the seed
     * of its keyed draws and the rank heads' weights (text: {@code sources SORTER <seed> <fetch>/<read>/<await> weights})
     */
    public SourceChoice sources = SourceChoice.IMPLEMENTATION;
    public long sourcesSeed;
    /**
     * the seed of the rounds' keyed gene draws, the weights
     * they are drawn with, and the rounds' explicit genes by key (text: {@code levels <seed> <cut weights>
     * <fate weights> ...}, then {@code round ...} lines, see {@link RoundGenes})
     */
    public long levelsSeed;
    public float[] cutLevelWeights, fateWeights;
    /** see {@link Options#late}; text {@code late <lengthWeights> <horizonPerFlow>} (absent: ROUND) */
    public Late late = Late.ROUND;
    public float[] lateLengthWeights = { 0.4f, 0.4f, 0.2f };
    public float lateHorizonPerFlow = 10f;
    /** see {@link Options#placeCoord}; text {@code placeCoord <recoveryCoordHeadWeight>} (absent: LEGACY) */
    public PlaceCoord placeCoord = PlaceCoord.LEGACY;
    public float recoveryCoordHeadWeight = 0.01f;
    /** see {@link Options#restSupersededDrop}, {@link Options#neitherHeadChances}, {@link Options#seqHeadRank} */
    public float restSupersededDrop = 0f;
    public @javax.annotation.Nullable float[] neitherHeadChances;
    public boolean seqHeadRank = false, neitherQuorum = false;
    public DeadCrash deadCrashAt = DeadCrash.IMMEDIATE;
    /** see {@link Options#waiter} */
    public Waiter waiter = Waiter.SHORT;
    /** see {@link Options#seqClock} */
    public SeqClock seqClock = SeqClock.EVENTS;
    /** see {@link Options#seqFate} */
    public SeqFate seqFate = SeqFate.RULES;
    /** see {@link Options#idle} */
    public Idle idle = Idle.TAIL;
    /** see {@link Options#homeRuns} and its parameters; {@link #homePlaceWeights} the placement weights of scheduled Home runs */
    public HomeRuns homeRuns = HomeRuns.TAIL;
    public float homeRunChance, homeProtocolShare;
    public int homeRunSpread, homeRunMax;
    public float[] homePlaceWeights;
    public boolean placeAwayFromCoords = false;
    public float homeCoordChance = 1f;
    /** see {@link Options#seqOlderFirst} */
    public float seqOlderFirst = 0f;
    /** (text {@code levelsCuts <PreAccept cut weights>} when set; see {@link Options#preAcceptCutWeights}) */
    public float[] preAcceptCutWeights;
    /** under LEVELS, the run's TxnId skew scale (text {@code levelsSkew <scale>} when above 0; see {@link Options#txnIdSkewWeights}) */
    public int txnIdSkew;
    /** under LEVELS, the slow levels' weights (see {@link Options#slowLevelWeights}; text {@code slowLevels}, absent: null, none) */
    public @javax.annotation.Nullable float[] slowLevelWeights;
    /** under LEVELS, the timeout classes' weights (see {@link Options#timeoutDelayWeights}; text {@code timeoutDelays}, absent: null, TAIL) */
    public @javax.annotation.Nullable float[] timeoutDelayWeights;
    /** under LEVELLED replies, the reply fates' weights (see {@link Options#replyFateWeights}; text {@code replyFates}, absent: null, DELIVER) */
    public @javax.annotation.Nullable float[] replyFateWeights;
    /** the TxnId skew scales {@link Options#txnIdSkewWeights} draws among */
    public static final int[] TXNID_SKEW_SCALES = { 0, 100, 250, 600 };
    /**
     * (text {@code catchUpOwn} if true, {@code crashReplies <weights>}, always printed; see {@link Options#levelsCatchUpOwn},
     * {@link Options#crashReplyWeights}; null weights mean the default ones)
     */
    public boolean levelsCatchUpOwn;
    public float[] crashReplyWeights;
    public float[] modeWeights, kindActivity, catchUpPreAccept, catchUpAccept, catchUpCommit, catchUpAux;
    public float placeBeforeChance;
    public float[] insideLevelWeights;
    /** under LEVELS, the suspect feature's chance per recovery and its variants' weights (0 and absent in texts before it) */
    public float suspectChance;
    public float[] suspectWeights;
    /**
     * flows start at anchors (R-interleaving.md 4.4): a recovery once its transaction's round has reached a level, a
     * coordinator after the first once an earlier transaction's has; their weights (text: {@code anchors <recovery
     * weights> <coordinator weights> <all chance>}, required: the starts without anchors were retired with
     * anchors=false, R-simplify.md P8), and explicit anchors by flow label (text: {@code anchor <label> <spec>}, see
     * {@code RoundEngine.Anchor})
     */
    /** under LEVELS, the chance a round's shards after the first draw their own genes (keyed; text {@code perShard <chance>}, absent 0) */
    public float levelsPerShardChance;
    public float[] recoveryAnchorWeights, coordinatorAnchorWeights;
    /**
     * the node faults' and other-transaction anchors' weights (text {@code faultAnchors}, {@code otherAnchors}), and the
     * planned fetches' phase weights ({@code fetchAnchors}); null where they equal what a schedule without the line
     * uses (the recoveries' weights, uniform, the fetch chances or their defaults), so that such texts are unchanged
     */
    public @javax.annotation.Nullable float[] faultAnchorWeights, otherAnchorWeights, fetchPhaseWeights;
    public float anchorAllChance;
    /** under LEVELS, the review round's parameters (see {@link Options#anchorUnrelatedChance}; text {@code levelsRules ...}, absent the defaults) */
    public float anchorUnrelatedChance = 0.1f;
    public float anchorOtherChance = 0.1f;
    /** see {@link Options#anchorOtherCoordChance} (0: off) and its weights (null when off) */
    public float anchorOtherCoordChance;
    /** see {@link Options#recSameNodeChance} */
    public float recSameNodeChance;
    /** see {@link Options#fateSharedShare}, {@link Options#fateFinalShare}, {@link Options#fateSplitShare} (text {@code fateModes}) */
    public float fateSharedShare, fateFinalShare, fateSplitShare;
    /** see {@link Options#relLateBlindDecided} (text {@code relations w,w,w focus contrast}); null if no weight is positive */
    public @javax.annotation.Nullable float[] relationWeights;
    public float relFocusChance, relContrast;
    /** see {@link Options#relVersion} (text: a fifth {@code relations} token if above 1) */
    public int relVersion = 1;
    /** see {@link Options#relPartnerNoCrash} (text: a sixth {@code relations} token {@code noPartnerCrash}) */
    public boolean relPartnerNoCrash;
    /** see {@link Options#relQuiesceHolds} (text: a {@code relations} token {@code quiesce=<value>} unless OLDEST) */
    public QuiesceHolds relQuiesceHolds = QuiesceHolds.OLDEST;
    /** see {@link Options#holdChance} (text {@code holds chance kindWeights all}; 0: none) */
    public float holdChance, holdAllChance;
    public @javax.annotation.Nullable float[] holdKindWeights;
    /** see {@link Options#holdReleaseWeights} (text: a {@code holds} token {@code release=<weights>}; null: MET only) and {@link Options#holdInvalidationChance} (token {@code inv=<chance>}) */
    public @javax.annotation.Nullable float[] holdReleaseWeights;
    public float holdInvalidationChance;
    /** explicit relation genes by {@code <recovery label>:<key index>}: {@code <VALUE>[/<spread>] <partner op>} or {@code NONE} (text {@code relation <label> <k> ...}) */
    public final java.util.TreeMap<String, String> relationGenes = new java.util.TreeMap<>();

    /** a planned flow's fate structure (see {@link #drawKey}) */
    public enum FateMode { FRESH, SHARED, FINAL, SPLIT }
    /** see {@link Options#relQuiesceHolds} */
    public enum QuiesceHolds { OLDEST, OWN_FIRST, OWN_ONLY }

    /** @return the fate mode of the planned flow with this label, keyed by the levels seed and the label (FRESH without shares) */
    public FateMode fateMode(String flowLabel)
    {
        if (fateSharedShare <= 0 && fateFinalShare <= 0 && fateSplitShare <= 0) return FateMode.FRESH;
        float shared = fateSharedShare, fin = fateFinalShare, split = fateSplitShare, total = shared + fin + split;
        if (total > 1) { shared /= total; fin /= total; split /= total; }
        // (SPLIT's interval follows FINAL's, so that with no split share every flow's mode is as before: matched arms)
        double u = unitOf(mix(levelsSeed ^ mix(("fateMode:" + flowLabel).hashCode())));
        return u < shared ? FateMode.SHARED : u < shared + fin ? FateMode.FINAL : u < shared + fin + split ? FateMode.SPLIT : FateMode.FRESH;
    }

    /**
     * @return the key a round's keyed genes are drawn with (Track A R52; A-control.md, "Fate structure per coordinator
     *         flow"): its own under FRESH (and for keys of no planned flow); under SHARED the flow's {@code <flow>/*};
     *         under FINAL {@code <flow>/final} for the COMMIT and APPLY kinds, its own otherwise; under SPLIT
     *         {@code <flow>/ballot} for the ballot rounds (keys PA, BR, AC, CM: PreAccept, BeginRecovery/BeginInvalidation,
     *         Accept/NotAccept, Commit/Stable/StableThenRead/CommitInvalidate) and {@code <flow>/final} for Apply (AP), its
     *         own otherwise
     */
    public String drawKey(String key)
    {
        if (fateSharedShare <= 0 && fateFinalShare <= 0 && fateSplitShare <= 0) return key;
        int slash = key.lastIndexOf('/'), hash = key.lastIndexOf('#');
        if (slash <= 0 || hash < slash || key.indexOf(':') >= 0) return key;
        String flow = key.substring(0, slash);
        switch (fateMode(flow))
        {
            default: return key;
            case SHARED: return flow + "/*";
            case FINAL:
            {
                Levels.RoundKind kind = Mutations.kindOfKey(key);
                return kind == Levels.RoundKind.COMMIT || kind == Levels.RoundKind.APPLY ? flow + "/final" : key;
            }
            case SPLIT:
            {
                Levels.RoundKind kind = Mutations.kindOfKey(key);
                if (kind == Levels.RoundKind.APPLY) return flow + "/final";
                return kind == Levels.RoundKind.AUX ? key : flow + "/ballot";
            }
        }
    }
    public @javax.annotation.Nullable float[] otherCoordAnchorWeights;
    public float[] recoveryYHeadWeights = { 0.1f, 0.1f };
    /** (text {@code levelsHeads <cut weights> <catch-up weights>} when not the defaults; "-" for none) */
    public float[] cutHeadWeights = { 0.5f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.1f }, catchUpHeadWeights = { 0.6f, 0.2f, 0.2f };
    /** (text {@code levelsLate <superseded weights or -> <suspect deliver chance>} when not the defaults) */
    public float[] supersededWeights = { 0.45f, 0.35f, 0.2f, 0.65f, 0.15f, 0.2f, 0.4f, 0.4f, 0.2f };
    public float suspectDeliverChance = 0.75f;
    /** (text {@code levelsWitness false false <pair timestamp chance> <pair weights>}) */
    public float pairTimestampChance = 0f;
    public float[] pairTimestampWeights = { 0.35f, 0.35f, 0.3f };
    static final float[] PAIR_TIMESTAMPS = { 0.35f, 0.35f, 0.3f };
    /** the default crash reply weights ({@link Options#crashReplyWeights}), for a schedule without them */
    static final float[] CRASH_REPLIES = { 0.1f, 0.1f, 0.1f, 0.4f, 0.1f, 0.2f };
    static final float[] SUPERSEDED = { 0.45f, 0.35f, 0.2f, 0.65f, 0.15f, 0.2f, 0.4f, 0.4f, 0.2f };
    static final float[] CUT_HEADS = { 0.5f, 0.1f, 0.1f, 0.05f, 0.05f, 0.1f, 0.1f }, CATCH_UP_HEADS = { 0.6f, 0.2f, 0.2f };
    public final java.util.TreeMap<String, String> anchorGenes = new java.util.TreeMap<>();
    /** under LEVELS, explicit suspect-feature genes by recovery label: on, off, or a variant (text {@code suspect <label> <value>}) */
    public final java.util.TreeMap<String, String> suspectGenes = new java.util.TreeMap<>();
    /** under LEVELS with {@link #crashReplyWeights}, explicit crash reply levels by flow label (text {@code crashReply <label> <level>}) */
    public final java.util.TreeMap<String, String> crashReplyGenes = new java.util.TreeMap<>();
    /** under LEVELS, the run's reply mode and its weights (text: {@code replies LEVELLED <reply level weights> <reply catch-up weights>}) */
    public Replies replies = Replies.IMMEDIATE;
    public float[] replyLevelWeights, replyCatchUpWeights;
    public final java.util.TreeMap<String, RoundGenes> roundGenes = new java.util.TreeMap<>();
    public float[] fetchSourceWeights, readSourceWeights, awaitSourceWeights;
    /** a direct Invalidate is given one shard of X's, chosen by the recovery's {@link FlowGenes#shardIndex}, with the home shard's relative weight (the scope ROUTE was retired, R-simplify.md P8) */
    public float invalidateHomeWeight = 1f;
    /** the fetch gate's chances by {@link FetchPhase}, and the seed of the per (transaction, node, phase) draws (text: {@code fetchPhase <seed> <c0>,<c1>,<c2>,<c3>}) */
    public float[] fetchChances;
    public long fetchSeed;
    /** {@link Options#entryWeights}, copied at generation, as they act at the start (text: {@code entryWeights <w>}) */
    public float[] entryWeights = new Options().entryWeights;
    /**
     * if non-zero, flows the schedule does not plan (unplanned recoveries and Waiting fetches, clients' polls) are given
     * genes when they first appear, from streams keyed by this seed and their labels (PLAN.md Track A3; see
     * {@code ScheduleDirector#unplanned}); else their messages are delivered only once nothing scheduled can proceed
     */
    public long unplannedSeed;
    /**
     * if non-zero, progress log entries that no planned start uses are runs of their own at drawn positions (PLAN.md
     * Track A3b; see {@code ScheduleDirector#progressLogPart}), from this seed; else they run only in the liveness tail
     */
    public long progressLogSeed;
    /** (measurement only, not in the text form) under {@link CrashModel#RUN}, the run's drawn crash chances: coordinator/first recovery/decay */
    public transient String crashRates;
    /**
     * Salts of the director's seeded draws (Track R's review, proposal 10b), so that the search can redraw one keyed
     * part of them without reseeding the rest: {@code unplanned:T<op>.<KIND>} for unplanned flows of a transaction and kind
     * (their genes and auxiliary positions; KIND as {@code Flow.Kind}), {@code fetch:T<op>@<PHASE>} for the phase
     * draws of a transaction's Waiting fetches (every node's), {@code plog:T<op>} for the positions of a transaction's
     * scheduled progress log runs. Each mixes into its draws by xor, so an absent salt (0) leaves them as before.
     * Text: {@code salts <key>=<salt>,...}
     */
    public final java.util.TreeMap<String, Long> salts = new java.util.TreeMap<>();
    /** each transaction's configuration genes, and the shards' electorate genes (null entries: full electorates), drawn last (see {@link ScheduleConfig}; Track R's proposal 8); null in a text without them, when the run takes Scenario's genome's (the source SCENARIO was retired as an option, R-simplify.md P8) */
    public @javax.annotation.Nullable List<ScheduleConfig.TxnConfig> txnConfig;
    public @javax.annotation.Nullable ScheduleConfig.ElectorateGenes[] electorates;
    /**
     * (not in the text) the entries of {@link #electorates} the run's touched shards read (shard index modulo their
     * number), set by the genome before a mutation (see {@link Options#electorateEdit}); null if not known
     */
    public transient @javax.annotation.Nullable int[] electorateEntriesRead;
    /** see {@link Options#tailActionChance} (text: {@code tailActionChance <c>}, absent meaning 1/2) */
    public float tailActionChance = 0.5f;
    /**
     * the seed of the liveness tail's keyed picks (text {@code tailSeed <seed>}): its benign actions, throttled
     * releases and local timeouts are picked by their stable keys hashed with this seed (R-simplify.md P2; see Tail)
     */
    public long tailSeed;

    /** @return the salt of the key (see {@link #salts}), or 0 */
    public long salt(String key)
    {
        Long salt = salts.isEmpty() ? null : salts.get(key);
        return salt == null ? 0 : salt;
    }
    public final List<FaultGenes> faults = new ArrayList<>();

    /**
     * Draw a schedule for {@code txnCount} transactions (labelled {@code T0}, {@code T1}, ... by their plan's index)
     */
    public static Schedule random(RandomSource random, int txnCount, Options options)
    {
        Schedule schedule = new Schedule();
        schedule.crashEndsCoordination = options.crashEndsCoordination;
        schedule.entryWeights = options.entryWeights.clone();
        // drawn first (as it decides the options of every other draw), but only if enabled
        if (options.metaChance > 0 && random.decide(options.metaChance))
        {
            schedule.meta = Meta.random(random, options);
            options = schedule.meta.options;
        }
        if (options.laws != null)
        {
            // the run's parameters drawn by their laws (Laws), before every other draw that uses them
            options = options.copy();
            schedule.lawsDrawn = options.laws.draw(random, options);
        }
        float decay = 1f;
        if (options.crashModel == CrashModel.RUN)
        {
            // the run's crash rates (CrashModel): drawn first, from the run's stream
            options = runCrashOptions(random, options);
            decay = runCrashDecay(random, options);
            schedule.crashRates = options.coordinatorCrashChance + "/" + options.firstRecoveryCrashChance + "/" + decay;
        }
        for (int op = 0 ; op < txnCount ; ++op)
            schedule.flows.addAll(transaction(random, options, op, decay));
        if (options.faultChance > 0 && random.decide(options.faultChance))
        {
            int count = 1 + (options.faultCountWeights == null ? random.nextInt(options.maxFaults) : index(random, options.faultCountWeights));
            for (int i = 0 ; i < count ; ++i)
                schedule.faults.add(fault(random, options, txnCount));
        }
        if (options.localTimeoutChance > 0)
        {
            for (FlowGenes flow : schedule.flows)
            {
                if (flow.type != FlowType.COORD || !random.decide(options.localTimeoutChance))
                    continue;
                LocalTimeoutGenes timeout = new LocalTimeoutGenes();
                timeout.type = "ExecuteTxn.LocalExecute";
                flow.localTimeouts = new ArrayList<>(List.of(timeout));
            }
        }
        if (options.crossRecoveryChance > 0 && txnCount > 1 && random.decide(options.crossRecoveryChance))
            interleaveRecoveries(random, options, schedule);
        if (options.unplannedChance > 0 && random.decide(options.unplannedChance))
            schedule.unplannedSeed = random.nextLong() | 1;
        if (options.progressLogChance > 0 && random.decide(options.progressLogChance))
            schedule.progressLogSeed = random.nextLong() | 1;
        {
            for (FlowGenes flow : schedule.flows)
                if (flow.type == FlowType.REC)
                    drawPlace(random, options, flow, txnCount);
        }
        {
            schedule.invalidateHomeWeight = options.invalidateHomeWeight;
            for (FlowGenes flow : schedule.flows)
                if (flow.type == FlowType.REC)
                    flow.shardIndex = random.nextInt(1 << 16);
        }
        {
            schedule.fetchChances = options.fetchChances.clone();
            schedule.fetchSeed = random.nextLong() | 1;
        }
        schedule.tailActionChance = options.tailActionChance;
        schedule.tailSeed = random.nextLong() | 1;
        if (options.crashNodeChance > 0)
        {
            for (FlowGenes flow : schedule.flows)
                if (flow.crashAfter >= 0)
                    drawCrashNode(random, options, flow);
        }
        ScheduleConfig.draw(random, options, schedule, txnCount);
        {
            schedule.levelsSeed = random.nextLong() | 1;
            schedule.cutLevelWeights = options.cutLevelWeights.clone();
            schedule.preAcceptCutWeights = preAcceptCutProfile(options, schedule.levelsSeed);
            if (options.txnIdSkewWeights != null)
                schedule.txnIdSkew = TXNID_SKEW_SCALES[pickIndex(options.txnIdSkewWeights, unitOf(mix(schedule.levelsSeed ^ 0x5CE3D7L)))];
            gaps(schedule, options);
            schedule.levelsCatchUpOwn = options.levelsCatchUpOwn;
            schedule.crashReplyWeights = options.crashReplyWeights != null ? options.crashReplyWeights.clone() : null;
            schedule.fateWeights = options.fateWeights.clone();
            schedule.fateSharedShare = options.fateSharedShare;
            schedule.fateFinalShare = options.fateFinalShare;
            schedule.fateSplitShare = options.fateSplitShare;
            schedule.relationsFrom(options);
            schedule.holdChance = options.holdChance;
            schedule.holdAllChance = options.holdChance > 0 ? options.holdAllChance : 0;
            schedule.holdKindWeights = options.holdChance > 0 ? options.holdKindWeights.clone() : null;
            schedule.holdReleaseWeights = options.holdChance > 0 && options.holdReleaseWeights.length > 1 && options.holdReleaseWeights[1] > 0 ? options.holdReleaseWeights.clone() : null;
            schedule.holdInvalidationChance = options.holdChance > 0 ? options.holdInvalidationChance : 0;
            schedule.late = options.late;
            schedule.lateLengthWeights = options.lateLengthWeights.clone();
            schedule.lateHorizonPerFlow = options.lateHorizonPerFlow;
            schedule.placeCoord = options.placeCoord;
            schedule.recoveryCoordHeadWeight = options.recoveryCoordHeadWeight;
            schedule.restSupersededDrop = options.restSupersededDrop;
            schedule.neitherHeadChances = options.neitherHeadChances == null ? null : options.neitherHeadChances.clone();
            schedule.seqHeadRank = options.seqHeadRank;
            schedule.neitherQuorum = options.neitherQuorum;
            schedule.deadCrashAt = options.deadCrashAt;
            schedule.waiter = options.waiter;
            schedule.seqClock = options.seqClock;
            schedule.seqFate = options.seqFate;
            schedule.idle = options.idle;
            if (options.homeRuns == HomeRuns.GENES) homeRunsOf(schedule, options, txnCount);
            schedule.placeAwayFromCoords = options.placeAwayFromCoords;
            schedule.homeCoordChance = options.homeCoordChance;
            schedule.seqOlderFirst = options.seqOlderFirst;
            schedule.modeWeights = options.modeWeights.clone();
            schedule.kindActivity = options.kindActivity.clone();
            schedule.catchUpPreAccept = options.catchUpPreAccept.clone();
            schedule.catchUpAccept = options.catchUpAccept.clone();
            schedule.catchUpCommit = options.catchUpCommit.clone();
            schedule.catchUpAux = options.catchUpAux.clone();
            schedule.placeBeforeChance = options.placeBeforeChance;
            schedule.insideLevelWeights = options.insideLevelWeights.clone();
            schedule.suspectChance = options.suspectChance;
            schedule.suspectWeights = options.suspectWeights.clone();
            schedule.levelsPerShardChance = options.perShardChance;
            schedule.anchorUnrelatedChance = options.anchorUnrelatedChance;
            schedule.anchorOtherChance = options.anchorOtherChance;
            schedule.anchorOtherCoordChance = options.anchorOtherCoordChance;
            schedule.recSameNodeChance = options.recSameNodeChance;
            schedule.otherCoordAnchorWeights = options.anchorOtherCoordChance > 0 ? options.otherCoordAnchorWeights.clone() : null;
            schedule.recoveryYHeadWeights = options.recoveryYHeadWeights == null ? new float[2] : options.recoveryYHeadWeights.clone();
            if (!gapOn(schedule, options, 1)) schedule.cutHeadWeights = options.cutHeadWeights == null ? null : options.cutHeadWeights.clone();
            schedule.catchUpHeadWeights = options.catchUpHeadWeights == null ? null : options.catchUpHeadWeights.clone();
            schedule.supersededWeights = options.supersededWeights == null ? null : options.supersededWeights.clone();
            schedule.suspectDeliverChance = options.suspectDeliverChance;
            schedule.pairTimestampChance = options.pairTimestampChance;
            schedule.pairTimestampWeights = options.pairTimestampWeights == null ? PAIR_TIMESTAMPS.clone() : options.pairTimestampWeights.clone();
            schedule.fetchPhaseWeights = carried(options.fetchPhaseWeights, schedule.fetchChances != null ? schedule.fetchChances : FETCH_PHASE_LEGACY);
            {
                schedule.recoveryAnchorWeights = options.recoveryAnchorWeights.clone();
                boolean alternative = options.coordinatorAnchorProfileChance > 0 && options.coordinatorAnchorProfileWeights != null
                                      && unitOf(mix(schedule.levelsSeed ^ 0xA7C40F11EL)) < options.coordinatorAnchorProfileChance;
                schedule.coordinatorAnchorWeights = (alternative ? options.coordinatorAnchorProfileWeights : options.coordinatorAnchorWeights).clone();
                schedule.anchorAllChance = options.anchorAllChance;
                schedule.faultAnchorWeights = carried(options.faultAnchorWeights, options.recoveryAnchorWeights);
                schedule.otherAnchorWeights = carried(options.otherAnchorWeights, OTHER_ANCHORS_LEGACY);
            }
            if (!random.decide(options.replyImmediateChance))
            {
                schedule.replies = Replies.LEVELLED;
                schedule.replyLevelWeights = options.replyLevelWeights.clone();
                schedule.replyCatchUpWeights = options.replyCatchUpWeights.clone();
            }
        }
        if (options.sources == SourceChoice.SORTER)
        {
            schedule.sources = SourceChoice.SORTER;
            schedule.sourcesSeed = random.nextLong() | 1;
            schedule.fetchSourceWeights = options.fetchSourceWeights.clone();
            schedule.readSourceWeights = options.readSourceWeights.clone();
            schedule.awaitSourceWeights = options.awaitSourceWeights.clone();
        }
        return schedule;
    }

    /** the gap mechanisms' salts (see {@link Options#gapShares}) */
    static final long[] GAP_SALTS = { 0x6A93L, 0x6A95L, 0x6A91L, 0x6A96L };

    /** @return whether the run has gap mechanism {@code i} on (see {@link Options#gapShares}): a keyed draw of its levels seed */
    static boolean gapOn(Schedule schedule, Options options, int i)
    {
        return options.gapShares != null && i < options.gapShares.length && unitOf(mix(schedule.levelsSeed ^ GAP_SALTS[i])) < options.gapShares[i];
    }

    /** the gap mechanisms' weights of a run (see {@link Options#gapShares}), null where off (G5: the cut heads, set by the caller) */
    static void gaps(Schedule schedule, Options options)
    {
        schedule.slowLevelWeights = gapOn(schedule, options, 0) && options.slowLevelWeights != null ? options.slowLevelWeights.clone() : null;
        if (gapOn(schedule, options, 1)) schedule.cutHeadWeights = options.cutHeadYCoordWeights.clone();
        schedule.replyFateWeights = gapOn(schedule, options, 2) && options.replyFateWeights != null ? options.replyFateWeights.clone() : null;
        schedule.timeoutDelayWeights = gapOn(schedule, options, 3) && options.timeoutDelayWeights != null ? options.timeoutDelayWeights.clone() : null;
    }

    /** what a schedule without a {@code fetchAnchors} or {@code otherAnchors} line uses */
    static final float[] FETCH_PHASE_LEGACY = { 0.05f, 0.05f, 0.3f, 1f }, OTHER_ANCHORS_LEGACY = { 1, 1, 1 };

    /** @return a copy of the weights, or null if they equal what the schedule uses without them */
    static @javax.annotation.Nullable float[] carried(float[] weights, float[] legacy)
    {
        return java.util.Arrays.equals(weights, legacy) ? null : weights.clone();
    }

    /**
     * Re-copy into a drawn schedule the parameters {@link #random} copies from its options (the ones its text carries
     * for the engine), keeping everything drawn: so that a run with a parameter changed and the draws fixed shows
     * whether the engine reads it (FeatureCoverage's read check, R-simplify.md P3). With the options it was drawn
     * with, it changes nothing. Kept beside {@link #random}: a parameter copied there but not here is reported by the
     * read check as unread.
     */
    public static void carry(Schedule schedule, Options options)
    {
        schedule.crashEndsCoordination = options.crashEndsCoordination;
        schedule.entryWeights = options.entryWeights.clone();
        schedule.tailActionChance = options.tailActionChance;
        schedule.invalidateHomeWeight = options.invalidateHomeWeight;
        if (schedule.fetchSeed != 0)
            schedule.fetchChances = options.fetchChances.clone();
        // (the round events' parameters)
        {
            schedule.cutLevelWeights = options.cutLevelWeights.clone();
            schedule.preAcceptCutWeights = preAcceptCutProfile(options, schedule.levelsSeed);
            schedule.txnIdSkew = options.txnIdSkewWeights == null ? 0 : TXNID_SKEW_SCALES[pickIndex(options.txnIdSkewWeights, unitOf(mix(schedule.levelsSeed ^ 0x5CE3D7L)))];
            gaps(schedule, options);
            schedule.levelsCatchUpOwn = options.levelsCatchUpOwn;
            schedule.crashReplyWeights = options.crashReplyWeights != null ? options.crashReplyWeights.clone() : null;
            schedule.fateWeights = options.fateWeights.clone();
            schedule.fateSharedShare = options.fateSharedShare;
            schedule.fateFinalShare = options.fateFinalShare;
            schedule.fateSplitShare = options.fateSplitShare;
            schedule.relationsFrom(options);
            schedule.holdChance = options.holdChance;
            schedule.holdAllChance = options.holdChance > 0 ? options.holdAllChance : 0;
            schedule.holdKindWeights = options.holdChance > 0 ? options.holdKindWeights.clone() : null;
            schedule.holdReleaseWeights = options.holdChance > 0 && options.holdReleaseWeights.length > 1 && options.holdReleaseWeights[1] > 0 ? options.holdReleaseWeights.clone() : null;
            schedule.holdInvalidationChance = options.holdChance > 0 ? options.holdInvalidationChance : 0;
            schedule.late = options.late;
            schedule.lateLengthWeights = options.lateLengthWeights.clone();
            schedule.lateHorizonPerFlow = options.lateHorizonPerFlow;
            schedule.placeCoord = options.placeCoord;
            schedule.recoveryCoordHeadWeight = options.recoveryCoordHeadWeight;
            schedule.restSupersededDrop = options.restSupersededDrop;
            schedule.neitherHeadChances = options.neitherHeadChances == null ? null : options.neitherHeadChances.clone();
            schedule.seqHeadRank = options.seqHeadRank;
            schedule.neitherQuorum = options.neitherQuorum;
            schedule.deadCrashAt = options.deadCrashAt;
            schedule.waiter = options.waiter;
            schedule.seqClock = options.seqClock;
            schedule.seqFate = options.seqFate;
            schedule.idle = options.idle;
            schedule.homeRuns = options.homeRuns;
            if (options.homeRuns == HomeRuns.GENES)
            {
                int txns = 0;
                for (FlowGenes f : schedule.flows) txns = Math.max(txns, f.op + 1);
                homeRunsOf(schedule, options, txns);
            }
            schedule.placeAwayFromCoords = options.placeAwayFromCoords;
            schedule.homeCoordChance = options.homeCoordChance;
            schedule.seqOlderFirst = options.seqOlderFirst;
            schedule.modeWeights = options.modeWeights.clone();
            schedule.kindActivity = options.kindActivity.clone();
            schedule.catchUpPreAccept = options.catchUpPreAccept.clone();
            schedule.catchUpAccept = options.catchUpAccept.clone();
            schedule.catchUpCommit = options.catchUpCommit.clone();
            schedule.catchUpAux = options.catchUpAux.clone();
            schedule.placeBeforeChance = options.placeBeforeChance;
            schedule.insideLevelWeights = options.insideLevelWeights.clone();
            schedule.suspectChance = options.suspectChance;
            schedule.suspectWeights = options.suspectWeights.clone();
            schedule.levelsPerShardChance = options.perShardChance;
            schedule.anchorUnrelatedChance = options.anchorUnrelatedChance;
            schedule.anchorOtherChance = options.anchorOtherChance;
            schedule.anchorOtherCoordChance = options.anchorOtherCoordChance;
            schedule.recSameNodeChance = options.recSameNodeChance;
            schedule.otherCoordAnchorWeights = options.anchorOtherCoordChance > 0 ? options.otherCoordAnchorWeights.clone() : null;
            schedule.recoveryYHeadWeights = options.recoveryYHeadWeights == null ? new float[2] : options.recoveryYHeadWeights.clone();
            if (!gapOn(schedule, options, 1)) schedule.cutHeadWeights = options.cutHeadWeights == null ? null : options.cutHeadWeights.clone();
            schedule.catchUpHeadWeights = options.catchUpHeadWeights == null ? null : options.catchUpHeadWeights.clone();
            schedule.supersededWeights = options.supersededWeights == null ? null : options.supersededWeights.clone();
            schedule.suspectDeliverChance = options.suspectDeliverChance;
            schedule.pairTimestampChance = options.pairTimestampChance;
            schedule.pairTimestampWeights = options.pairTimestampWeights == null ? PAIR_TIMESTAMPS.clone() : options.pairTimestampWeights.clone();
            schedule.fetchPhaseWeights = carried(options.fetchPhaseWeights, schedule.fetchChances != null ? schedule.fetchChances : FETCH_PHASE_LEGACY);
            {
                schedule.recoveryAnchorWeights = options.recoveryAnchorWeights.clone();
                boolean alternative = options.coordinatorAnchorProfileChance > 0 && options.coordinatorAnchorProfileWeights != null
                                      && unitOf(mix(schedule.levelsSeed ^ 0xA7C40F11EL)) < options.coordinatorAnchorProfileChance;
                schedule.coordinatorAnchorWeights = (alternative ? options.coordinatorAnchorProfileWeights : options.coordinatorAnchorWeights).clone();
                schedule.anchorAllChance = options.anchorAllChance;
                schedule.faultAnchorWeights = carried(options.faultAnchorWeights, options.recoveryAnchorWeights);
                schedule.otherAnchorWeights = carried(options.otherAnchorWeights, OTHER_ANCHORS_LEGACY);
            }
            if (schedule.replies == Replies.LEVELLED)
            {
                schedule.replyLevelWeights = options.replyLevelWeights.clone();
                schedule.replyCatchUpWeights = options.replyCatchUpWeights.clone();
            }
        }
        if (schedule.sources == SourceChoice.SORTER)
        {
            schedule.fetchSourceWeights = options.fetchSourceWeights.clone();
            schedule.readSourceWeights = options.readSourceWeights.clone();
            schedule.awaitSourceWeights = options.awaitSourceWeights.clone();
        }
    }

    /**
     * draw a recovery's placement (see {@link FlowGenes#place}): for an Invalidate start, NEITHER
     * with chance {@link Options#placeNeitherShare}; otherwise uniformly over the roles that can be non-empty, i.e.
     * X_ONLY alone if the run has one transaction, else the four roles other than NEITHER; then the index
     */
    static void drawPlace(RandomSource random, Options options, FlowGenes flow, int txnCount)
    {
        float[] weights = options.placeCoord == PlaceCoord.LOW ? java.util.Arrays.copyOf(options.placeWeights, Roles.PLACEMENT.size()) : java.util.Arrays.copyOf(options.placeWeights, 5);
        if (txnCount <= 1)
        {
            weights[Roles.PLACEMENT.index(Roles.Role.Y_COORD)] = 0;
            weights[Roles.PLACEMENT.index(Roles.Role.BOTH)] = 0;
            weights[Roles.PLACEMENT.index(Roles.Role.Y_ONLY)] = 0;
        }
        flow.place = pick(random, Roles.PLACEMENT.values(), weights);
        flow.placeIndex = random.nextInt(1 << 16);
        flow.entryDraw = random.nextFloat();
    }


    /** draw the recovery genes the generator draws last, for a recovery added by a mutation */
    static void drawStartGenes(RandomSource random, Options options, FlowGenes flow, int txnCount)
    {
        drawPlace(random, options, flow, txnCount);
        flow.shardIndex = random.nextInt(1 << 16);
    }




    /** @return the floats, comma separated */
    static String floats(float[] values)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0 ; i < values.length ; ++i) sb.append(i == 0 ? "" : ",").append(values[i]);
        return sb.toString();
    }

    /** @return the comma separated floats */
    public static float[] parseFloats(String text)
    {
        String[] parts = text.split(",");
        float[] values = new float[parts.length];
        for (int i = 0 ; i < parts.length ; ++i) values[i] = Float.parseFloat(parts[i]);
        return values;
    }


    /**
     * @return the entry point the quantile {@code u} chooses from the distribution {@code weights} (in {@link Entry}'s
     *         order; normalised here)
     */
    public static Entry entryOf(float[] weights, float u)
    {
        float total = 0;
        for (float w : weights) total += w;
        float r = u * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) return Entry.values()[i];
        }
        for (int i = weights.length - 1 ; i >= 0 ; --i)
            if (weights[i] > 0) return Entry.values()[i];
        return Entry.PREPARE;
    }


    private static @javax.annotation.Nullable FlowGenes flowOf(Schedule schedule, int op, FlowType type, int index)
    {
        for (FlowGenes f : schedule.flows)
            if (f.op == op && f.type == type && (type == FlowType.COORD || f.index == index)) return f;
        return null;
    }

    /**
     * Interleaved recoveries (plans/archive/REFACTOR_PLAN.md, "What the known faults need": for the faults the generator detects, the
     * rarest link after activation is an order between one transaction's recovery deciding and the other's recovery or
     * coordination): every transaction gets a recovery if it has none (after a coordinator crash, with the usual chance,
     * else competing with its coordinator). Later recoveries and crashes are as drawn.
     */
    static void interleaveRecoveries(RandomSource random, Options options, Schedule schedule)
    {
        int txnCount = 0;
        for (FlowGenes f : schedule.flows) txnCount = Math.max(txnCount, f.op + 1);
        for (int op = 0 ; op < txnCount ; ++op)
        {
            FlowGenes coord = flowOf(schedule, op, FlowType.COORD, 0);
            if (coord == null) continue;
            FlowGenes rec = flowOf(schedule, op, FlowType.REC, 1);
            if (rec == null)
            {
                if ((options.crashModel == CrashModel.LEGACY || options.crossCrash) && coord.crashAfter < 0 && random.decide(options.coordinatorCrashChance))
                { crash(random, coord); coord.crashSource = "cross"; }
                rec = flow(op, FlowType.REC, 1);
                // (CrashModel.RUN: as any transaction's first recovery)
                if (options.crashModel == CrashModel.RUN && !options.recCrashSuccessorOnly && random.decide(options.firstRecoveryCrashChance))
                { crash(random, rec); rec.crashSource = "cross"; }
                // (after the transaction's other flows, before its Waiting fetch, as the generator orders them)
                int at = schedule.flows.indexOf(coord) + 1;
                while (at < schedule.flows.size() && schedule.flows.get(at).op == op && schedule.flows.get(at).type == FlowType.REC) ++at;
                schedule.flows.add(at, rec);
            }
        }
    }

    /**
     * Draw the flows of one transaction, as {@link #random} does (but none of the genes drawn after every
     * transaction's flows, such as probes and late replies): its coordinator's (which may crash), its recoveries,
     * and perhaps a Waiting fetch
     */
    static List<FlowGenes> transaction(RandomSource random, Options options, int op)
    {
        return transaction(random, options, op, 1f);
    }

    /** see {@link #transaction(RandomSource, Options, int)}; under {@link CrashModel#RUN}, recovery k's crash chance is the first's times {@code decay}^(k-1) */
    static List<FlowGenes> transaction(RandomSource random, Options options, int op, float decay)
    {
        List<FlowGenes> flows = new ArrayList<>();
        FlowGenes coord = flow(op, FlowType.COORD, 0);
        if (random.decide(options.coordinatorCrashChance))
        { crash(random, coord); coord.crashSource = "coord"; }
        flows.add(coord);

        int recoveries = coord.crashAfter >= 0 ? (random.decide(options.secondRecoveryChance) ? 2 : 1)
                                               : (random.decide(options.competingRecoveryChance) ? 1 : 0);
        for (int index = 1 ; index <= recoveries ; ++index)
        {
            FlowGenes rec = flow(op, FlowType.REC, index);
            if (options.crashModel == CrashModel.RUN ? (!options.recCrashSuccessorOnly || index < recoveries) && random.decide(recoveryCrashChance(options) * (float) Math.pow(decay, index - 1))
                                                     : index < recoveries && random.decide(options.firstRecoveryCrashChance))
            { crash(random, rec); rec.crashSource = "rec"; }
            flows.add(rec);
        }
        if (random.decide(options.waitingChance))
            flows.add(flow(op, FlowType.WAITING, 1));
        return flows;
    }

    /** under {@link HomeRuns#GENES}, the schedule's Home run parameters (its placement weights as a recovery's, see {@link #drawPlace}) */
    static void homeRunsOf(Schedule schedule, Options options, int txnCount)
    {
        schedule.homeRuns = HomeRuns.GENES;
        schedule.homeRunChance = options.homeRunChance;
        schedule.homeRunSpread = options.homeRunSpread;
        schedule.homeRunMax = options.homeRunMax;
        schedule.homeProtocolShare = options.homeProtocolShare;
        float[] weights = java.util.Arrays.copyOf(options.placeWeights, Roles.PLACEMENT.size());
        if (options.placeCoord != PlaceCoord.LOW) weights[Roles.PLACEMENT.index(Roles.Role.X_COORD)] = 0;
        if (txnCount <= 1)
        {
            weights[Roles.PLACEMENT.index(Roles.Role.Y_COORD)] = 0;
            weights[Roles.PLACEMENT.index(Roles.Role.BOTH)] = 0;
            weights[Roles.PLACEMENT.index(Roles.Role.Y_ONLY)] = 0;
        }
        schedule.homePlaceWeights = weights;
    }

    /** under {@link CrashModel#RUN}, the first recovery's crash chance: {@link Options#handoffCrashChance} for handoffs, if set */
    static float recoveryCrashChance(Options options)
    {
        return options.recCrashSuccessorOnly && options.handoffCrashChance >= 0 ? options.handoffCrashChance : options.firstRecoveryCrashChance;
    }

    /** under {@link CrashModel#RUN}, a copy of the options with a run's crash chances drawn (see {@link CrashModel}) */
    static Options runCrashOptions(RandomSource random, Options options)
    {
        Options o = options.copy();
        float coord, rec;
        if (o.crashLaw == CrashLaw.TRIANGULAR)
        {
            coord = triangular(random.nextFloat(), o.coordCrashMin, o.coordCrashMax, o.coordCrashMode);
            rec = triangular(random.nextFloat(), o.recCrashLow, o.recCrashMax, o.recCrashMode);
        }
        else
        {
            coord = Math.min(o.crashChanceCap, o.coordCrashMax) * random.nextFloat();
            rec = logDoublings(random.nextFloat(), o.recCrashMin, o.crashChanceCap, o.recCrashPerDoubling);
        }
        // (Laws: a field with a law keeps the run's drawn value)
        if (o.laws == null || !o.laws.has("coordinatorCrashChance")) o.coordinatorCrashChance = coord;
        if (o.laws == null || !o.laws.has("firstRecoveryCrashChance")) o.firstRecoveryCrashChance = rec;
        return o;
    }

    /** the inverse distribution function at {@code u} of the triangular law over [min, max] with its mode at {@code mode} (clamped into it) */
    static float triangular(float u, float min, float max, float mode)
    {
        if (min <= 0) return triangular(u, max, mode);
        if (max <= min) return Math.max(0, Math.min(1, max));
        return (float) Math.min(1, min + triangular(u, max - min, mode - min));
    }

    /** the inverse distribution function at {@code u} of the triangular law over [0, max] with its mode at {@code mode} (clamped into it) */
    static float triangular(float u, float max, float mode)
    {
        if (max <= 0) return 0;
        double c = Math.max(0, Math.min(max, mode)) / max;
        double x = u < c ? Math.sqrt(u * c) : 1 - Math.sqrt((1 - u) * (1 - c));
        return (float) Math.min(1, x * max);
    }

    /**
     * the inverse distribution function at {@code u} of a chance in [min, max] whose log2 has density proportional to
     * {@code perDoubling}^(log2(p/min)): each doubling of the chance {@code perDoubling} times as likely as the previous
     */
    static float logDoublings(float u, float min, float max, float perDoubling)
    {
        if (min <= 0 || max <= min) return Math.max(0, Math.min(min, max));
        double l = Math.log(max / (double) min) / Math.log(2);
        double e;
        if (perDoubling <= 0) e = 0;
        else if (Math.abs(perDoubling - 1) < 1e-6) e = u * l;
        else
        {
            double lambda = -Math.log(perDoubling);
            e = -Math.log(1 - u * (1 - Math.exp(-lambda * l))) / lambda;
        }
        return (float) Math.min(max, min * Math.pow(2, e));
    }

    /** under {@link CrashModel#RUN}, a run's decay of successive recoveries' crash chances (see {@link CrashModel}) */
    static float runCrashDecay(RandomSource random, Options options)
    {
        return Math.min(0.9f, 2 * options.recoveryCrashDecay) * random.nextFloat();
    }

    /** draw a node fault, as {@link #random} does */
    static FaultGenes fault(RandomSource random, Options options, int txnCount)
    {
        FaultGenes fault = new FaultGenes();
        fault.target = pick(random, Roles.FAULT_TARGETS.values(), options.targetWeights);
        fault.index = fault.target == Roles.Role.ANY ? random.nextInt(1 << 16) : random.nextInt(txnCount);
        fault.slot = random.nextInt(Slot.values().length);
        fault.late = coin(random, options.faultLateChance);
        fault.recipient = random.nextInt(1 << 16);
        fault.recovery = 1 + index(random, options.faultRecoveryWeights);
        if (random.decide(options.healChance))
            fault.heal = random.nextDouble();
        return fault;
    }

    /** a flow's genes (its round indices; crashes, placement and the rest are drawn by the caller) */
    static FlowGenes flow(int op, FlowType type, int index)
    {
        return new FlowGenes(op, type, index, type == FlowType.WAITING ? 0 : Slot.values().length);
    }


    /** draw whether a crashing flow's crash takes its node down, and when it heals (see {@link FlowGenes#crashNode}) */
    static void drawCrashNode(RandomSource random, Options options, FlowGenes flow)
    {
        flow.crashNode = random.decide(options.crashNodeChance);
        flow.crashHeal = flow.crashNode && random.decide(options.healChance) ? random.nextDouble() : Double.NaN;
    }

    static void crash(RandomSource random, FlowGenes flow)
    {
        flow.crashAfter = random.nextInt(flow.slots);
    }

    static <T> T pick(RandomSource random, T[] values, float[] weights)
    {
        float total = 0;
        for (float w : weights) total += w;
        float r = random.nextFloat() * total;
        for (int i = 0 ; i < weights.length ; ++i)
        {
            r -= weights[i];
            if (r < 0) return values[i];
        }
        return values[weights.length - 1];
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder();
        if (meta != null)
            sb.append('\n').append(meta);
        for (FlowGenes flow : flows)
            sb.append('\n').append(flow);
        for (FaultGenes fault : faults)
            sb.append('\n').append(fault);
        return sb.toString();
    }

    /*
     * Text form (plans/archive/REFACTOR_PLAN.md, stage 2): one line per flow, slot, wave, fault and blend; slot and wave lines belong
     * to the flow before them. Positions are printed exactly, so that a schedule parsed from its text is the same.
     *
     *   flow T<op>.COORD|T<op>.REC<k>|T<op>.WAITING[<k>] [node=<id>] [crash=<round index>] [crashNode[=<heal>]] [entryPoint=<entry>] [place=<role>:<i>] [entry=<u>] [shard=<i>]
     *   local type=<timeout class> nth=<n>
     *   fault ANY index=<i>|COORDINATOR op=<op>|RECIPIENT op=<op> slot=<slot> early|late recipient=<i>|RECOVERER op=<op> recovery=<k>|NODE id=<id> [heal=<u>]
     *   slow <density> <seed>
     *   meta ... (see {@link Meta})
     *   bind ORDER (genes bound to steps in the order they occur; always written; KIND retired, R-simplify.md P8)
     *   starts DIRECT (recoveries started by the director; always written; PROGRESS_LOG retired, R-simplify.md P8)
     *   crashEndsCoordination (see {@link #crashEndsCoordination}; if absent, false)
     *   fetchGate PHASE (the fetch gate, with fetchPhase; always written; NONE and DISSEMINATED retired, R-simplify.md P8)
     *   unplanned <seed> (see {@link #unplannedSeed})
     *   progressLog <seed> (see {@link #progressLogSeed})
     *
     * A {@code <gene>} (a slot) is named FIRST|ACCEPT|COMMIT|APPLY when bound by kind, R0|R1|R2|R3 when bound in order
     * (see {@link #slotName}); either name parses. Lines beginning with '#' are comments.
     */

    public String toText()
    {
        StringBuilder sb = new StringBuilder();
        sb.append("generation ").append(GENERATION).append('\n');
        if (crashEndsCoordination)
            sb.append("crashEndsCoordination\n");
        sb.append("entryWeights ").append(floats(entryWeights)).append('\n');
        if (invalidateHomeWeight != 1f)
            sb.append("invalidateHomeWeight ").append(invalidateHomeWeight).append('\n');
        sb.append("fetchPhase ").append(fetchSeed).append(' ').append(floats(fetchChances)).append('\n');
        // (the round events' parameters)
        {
            sb.append("levels ").append(levelsSeed).append(' ').append(floats(cutLevelWeights)).append(' ').append(floats(fateWeights))
              .append(' ').append(floats(modeWeights)).append(' ').append(floats(kindActivity)).append(' ').append(floats(catchUpPreAccept))
              .append(' ').append(floats(catchUpAccept)).append(' ').append(floats(catchUpCommit)).append(' ').append(floats(catchUpAux))
              .append(' ').append(placeBeforeChance).append(' ').append(floats(insideLevelWeights))
              .append(' ').append(suspectChance).append(' ').append(floats(suspectWeights)).append('\n');
            if (replies == Replies.LEVELLED)
                sb.append("replies LEVELLED ").append(floats(replyLevelWeights)).append(' ').append(floats(replyCatchUpWeights)).append('\n');
            if (levelsPerShardChance > 0)
                sb.append("perShard ").append(levelsPerShardChance).append('\n');
            if (anchorUnrelatedChance != 0.1f || anchorOtherChance != 0.1f || !java.util.Arrays.equals(recoveryYHeadWeights, new float[] { 0.1f, 0.1f }))
                sb.append("anchorRules ").append(anchorUnrelatedChance).append(' ').append(anchorOtherChance).append(' ').append(floats(recoveryYHeadWeights)).append('\n');
            if (!java.util.Arrays.equals(supersededWeights, SUPERSEDED) || suspectDeliverChance != 0.75f)
                sb.append("superseded ").append(supersededWeights == null ? "-" : floats(supersededWeights)).append(' ').append(suspectDeliverChance).append('\n');
            if (preAcceptCutWeights != null)
                sb.append("preAcceptCuts ").append(floats(preAcceptCutWeights)).append('\n');
            if (txnIdSkew > 0)
                sb.append("txnIdSkew ").append(txnIdSkew).append('\n');
            if (slowLevelWeights != null)
                sb.append("slowLevels ").append(floats(slowLevelWeights)).append('\n');
            if (timeoutDelayWeights != null)
                sb.append("timeoutDelays ").append(floats(timeoutDelayWeights)).append('\n');
            if (late == Late.SEQUENCE)
                sb.append("late ").append(floats(lateLengthWeights)).append(' ').append(lateHorizonPerFlow).append('\n');
            if (placeCoord == PlaceCoord.LOW)
                sb.append("placeCoord ").append(recoveryCoordHeadWeight).append('\n');
            if (restSupersededDrop > 0)
                sb.append("restSuperseded ").append(restSupersededDrop).append('\n');
            if (neitherHeadChances != null)
                sb.append("neitherHeads ").append(floats(neitherHeadChances)).append('\n');
            if (seqHeadRank)
                sb.append("seqHeadRank\n");
            if (neitherQuorum)
                sb.append("neitherQuorum\n");
            if (deadCrashAt == DeadCrash.QUIESCENT)
                sb.append("deadCrash quiescent\n");
            if (waiter != Waiter.SHORT)
                sb.append("waiter ").append(waiter.name().toLowerCase()).append('\n');
            if (seqClock != SeqClock.EVENTS)
                sb.append("seqClock ").append(seqClock.name().toLowerCase()).append('\n');
            if (seqFate != SeqFate.RULES)
                sb.append("seqFate ").append(seqFate.name().toLowerCase()).append('\n');
            if (idle != Idle.TAIL)
                sb.append("idle ").append(idle.name().toLowerCase()).append('\n');
            if (homeRuns == HomeRuns.GENES)
            {
                sb.append("homeRuns genes ").append(homeRunChance).append(' ').append(homeRunSpread).append(' ').append(homeRunMax).append(' ').append(homeProtocolShare).append(' ');
                for (int i = 0 ; i < homePlaceWeights.length ; ++i) sb.append(i == 0 ? "" : "/").append(homePlaceWeights[i]);
                sb.append('\n');
            }
            if (placeAwayFromCoords)
                sb.append("placeAway\n");
            if (homeCoordChance < 1f)
                sb.append("homeCoord ").append(homeCoordChance).append('\n');
            if (seqOlderFirst > 0)
                sb.append("seqOlderFirst ").append(seqOlderFirst).append('\n');
            if (replyFateWeights != null)
                sb.append("replyFates ").append(floats(replyFateWeights)).append('\n');
            if (levelsCatchUpOwn)
                sb.append("catchUpOwn\n");
            sb.append("crashReplies ").append(floats(crashReplyWeights != null ? crashReplyWeights : CRASH_REPLIES)).append('\n');
            sb.append("pairTimestamps ").append(pairTimestampChance).append(' ').append(floats(pairTimestampWeights)).append('\n');
            if (!java.util.Arrays.equals(cutHeadWeights, CUT_HEADS) || !java.util.Arrays.equals(catchUpHeadWeights, CATCH_UP_HEADS))
                sb.append("heads ").append(cutHeadWeights == null ? "-" : floats(cutHeadWeights)).append(' ')
                  .append(catchUpHeadWeights == null ? "-" : floats(catchUpHeadWeights)).append('\n');
            sb.append("anchors ").append(floats(recoveryAnchorWeights)).append(' ').append(floats(coordinatorAnchorWeights)).append(' ').append(anchorAllChance).append('\n');
            if (faultAnchorWeights != null) sb.append("faultAnchors ").append(floats(faultAnchorWeights)).append('\n');
            if (otherAnchorWeights != null) sb.append("otherAnchors ").append(floats(otherAnchorWeights)).append('\n');
            if (recSameNodeChance > 0) sb.append("recSameNode ").append(recSameNodeChance).append('\n');
            if (fateSharedShare > 0 || fateFinalShare > 0 || fateSplitShare > 0)
                sb.append("fateModes ").append(fateSharedShare).append(' ').append(fateFinalShare).append(fateSplitShare > 0 ? " " + fateSplitShare : "").append('\n');
            if (holdChance > 0) sb.append("holds ").append(holdChance).append(' ').append(floats(holdKindWeights)).append(' ').append(holdAllChance)
                                  .append(holdReleaseWeights != null ? " release=" + floats(holdReleaseWeights) : "")
                                  .append(holdInvalidationChance > 0 ? " inv=" + holdInvalidationChance : "").append('\n');
            if (relationWeights != null) sb.append("relations ").append(floats(relationWeights)).append(' ').append(relFocusChance).append(' ').append(relContrast).append(relVersion > 1 || relPartnerNoCrash || relQuiesceHolds != QuiesceHolds.OLDEST ? " " + relVersion : "").append(relPartnerNoCrash ? " noPartnerCrash" : "").append(relQuiesceHolds != QuiesceHolds.OLDEST ? " quiesce=" + relQuiesceHolds : "").append('\n');
            for (java.util.Map.Entry<String, String> e : relationGenes.entrySet())
            {
                int colon = e.getKey().lastIndexOf(':');
                sb.append("relation ").append(e.getKey(), 0, colon).append(' ').append(e.getKey().substring(colon + 1)).append(' ').append(e.getValue()).append('\n');
            }
            if (anchorOtherCoordChance > 0) sb.append("otherCoordAnchors ").append(anchorOtherCoordChance).append(' ').append(floats(otherCoordAnchorWeights)).append('\n');
            if (fetchPhaseWeights != null) sb.append("fetchAnchors ").append(floats(fetchPhaseWeights)).append('\n');
            for (java.util.Map.Entry<String, String> e : anchorGenes.entrySet())
                sb.append("anchor ").append(e.getKey()).append(' ').append(e.getValue()).append('\n');
            for (java.util.Map.Entry<String, String> e : suspectGenes.entrySet())
                sb.append("suspect ").append(e.getKey()).append(' ').append(e.getValue()).append('\n');
            for (java.util.Map.Entry<String, String> e : crashReplyGenes.entrySet())
                sb.append("crashReply ").append(e.getKey()).append(' ').append(e.getValue()).append('\n');
            for (java.util.Map.Entry<String, RoundGenes> e : roundGenes.entrySet())
                sb.append("round ").append(e.getKey()).append(' ').append(e.getValue().toText()).append('\n');
        }
        if (sources == SourceChoice.SORTER)
            sb.append("sources SORTER ").append(sourcesSeed).append(' ').append(floats(fetchSourceWeights)).append(' ').append(floats(readSourceWeights)).append(' ').append(floats(awaitSourceWeights)).append('\n');
        if (meta != null)
            sb.append(meta.toText()).append('\n');
        if (lawsDrawn != null)
            sb.append("laws ").append(lawsDrawn).append('\n');
        for (FlowGenes flow : flows)
        {
            sb.append("flow ").append(flow.label());
            if (flow.node >= 0) sb.append(" node=").append(flow.node);
            if (flow.crashAfter >= 0) sb.append(" crash=").append(flow.crashAfter);
            if (flow.crashNode) sb.append(Double.isNaN(flow.crashHeal) ? " crashNode" : " crashNode=" + fmt(flow.crashHeal));
            if (flow.entryPoint != null) sb.append(" entryPoint=").append(flow.entryPoint);
            if (flow.place != null) sb.append(" place=").append(Roles.PLACEMENT.label(flow.place)).append(':').append(flow.placeIndex);
            if (!Float.isNaN(flow.entryDraw)) sb.append(" entry=").append(flow.entryDraw);
            if (flow.shardIndex >= 0) sb.append(" shard=").append(flow.shardIndex);
            sb.append('\n');
            if (flow.localTimeouts != null)
            {
                for (LocalTimeoutGenes timeout : flow.localTimeouts)
                    sb.append("  local ").append(timeout).append('\n');
            }
        }
        for (FaultGenes fault : faults)
        {
            sb.append("fault ").append(Roles.FAULT_TARGETS.label(fault.target));
            switch (fault.target)
            {
                default: throw new AssertionError();
                case ANY: sb.append(" index=").append(fault.index); break;
                case X_COORD: sb.append(" op=").append(fault.index); break;
                case RECIPIENT: sb.append(" op=").append(fault.index).append(" slot=").append(slotName(fault.slot)).append(fault.late ? " late" : " early").append(" recipient=").append(fault.recipient); break;
                case RECOVERER: sb.append(" op=").append(fault.index).append(" recovery=").append(fault.recovery); break;
                case NODE: sb.append(" id=").append(fault.index); break;
            }
            if (!Double.isNaN(fault.heal)) sb.append(" heal=").append(fmt(fault.heal));
            sb.append('\n');
        }
        if (unplannedSeed != 0)
            sb.append("unplanned ").append(unplannedSeed).append('\n');
        if (progressLogSeed != 0)
            sb.append("progressLog ").append(progressLogSeed).append('\n');
        if (txnConfig != null)
            for (int op = 0 ; op < txnConfig.size() ; ++op)
                sb.append(txnConfig.get(op).toText(op)).append('\n');
        if (electorates != null)
        {
            sb.append("electorates ").append(electorates.length).append('\n');
            for (int i = 0 ; i < electorates.length ; ++i)
                if (electorates[i] != null)
                    sb.append("electorate ").append(i).append(' ').append(electorates[i].excess).append(':').append(electorates[i].seed).append('\n');
        }
        if (tailActionChance != 0.5f)
            sb.append("tailActionChance ").append(tailActionChance).append('\n');
        sb.append("tailSeed ").append(tailSeed).append('\n');
        if (!salts.isEmpty())
        {
            sb.append("salts ");
            boolean first = true;
            for (java.util.Map.Entry<String, Long> e : salts.entrySet())
            {
                sb.append(first ? "" : ",").append(e.getKey()).append('=').append(e.getValue());
                first = false;
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    /**
     * @return the schedule of the text form (see {@link #toText})
     */
    public static Schedule parse(String text)
    {
        Schedule schedule = new Schedule();
        boolean generation = false, levels = false;
        FlowGenes flow = null;
        int lineNo = 0;
        for (String line : text.split("\n"))
        {
            ++lineNo;
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#"))
                continue;
            String[] tokens = line.split("\\s+");
            try
            {
                if (!generation && !tokens[0].equals("generation"))
                    throw new IllegalArgumentException("a schedule text not beginning with 'generation " + GENERATION + "': " + RETIRED);
                switch (tokens[0])
                {
                    default: throw new IllegalArgumentException("unknown line");
                    case "generation":
                        if (generation || (Integer.parseInt(tokens[1]) != GENERATION && Integer.parseInt(tokens[1]) != LEGACY_GENERATION))
                            throw new IllegalArgumentException("generation " + tokens[1] + ": " + RETIRED);
                        generation = true;
                        break;
                    case "flow":
                    {
                        flow = parseFlow(tokens);
                        schedule.flows.add(flow);
                        break;
                    }
                    case "local":
                    {
                        if (flow == null) throw new IllegalArgumentException("local before any flow");
                        if (flow.localTimeouts == null) flow.localTimeouts = new ArrayList<>();
                        LocalTimeoutGenes timeout = new LocalTimeoutGenes();
                        for (int i = 1 ; i < tokens.length ; ++i)
                        {
                            switch (key(tokens[i]))
                            {
                                default: throw new IllegalArgumentException("unknown " + key(tokens[i]));
                                case "type": timeout.type = value(tokens[i]); break;
                                case "nth": timeout.nth = Integer.parseInt(value(tokens[i])); break;
                            }
                        }
                        flow.localTimeouts.add(timeout);
                        break;
                    }
                    case "fault":
                        schedule.faults.add(parseFault(tokens));
                        break;
                    case "laws":
                        schedule.lawsDrawn = tokens[1];
                        break;
                    case "meta":
                        schedule.meta = Meta.parse(tokens);
                        break;
                    case "unplanned":
                        schedule.unplannedSeed = Long.parseLong(tokens[1]);
                        break;
                    case "progressLog":
                        schedule.progressLogSeed = Long.parseLong(tokens[1]);
                        break;
                    case "txn":
                    {
                        if (schedule.txnConfig == null) schedule.txnConfig = new ArrayList<>();
                        int op = Integer.parseInt(tokens[1]);
                        while (schedule.txnConfig.size() <= op) schedule.txnConfig.add(new ScheduleConfig.TxnConfig());
                        schedule.txnConfig.set(op, ScheduleConfig.TxnConfig.parse(tokens));
                        break;
                    }
                    case "electorates":
                        schedule.electorates = new ScheduleConfig.ElectorateGenes[Integer.parseInt(tokens[1])];
                        break;
                    case "electorate":
                    {
                        ScheduleConfig.ElectorateGenes genes = new ScheduleConfig.ElectorateGenes();
                        String[] f = tokens[2].split(":");
                        genes.excess = Integer.parseInt(f[0]);
                        genes.seed = Long.parseLong(f[1]);
                        schedule.electorates[Integer.parseInt(tokens[1])] = genes;
                        break;
                    }
                    case "tailActionChance":
                        schedule.tailActionChance = Float.parseFloat(tokens[1]);
                        break;
                    case "tailSeed":
                        schedule.tailSeed = Long.parseLong(tokens[1]);
                        break;
                    case "salts":
                        for (String entry : tokens[1].split(","))
                        {
                            int eq = entry.lastIndexOf('=');
                            schedule.salts.put(entry.substring(0, eq), Long.parseLong(entry.substring(eq + 1)));
                        }
                        break;
                    case "crashEndsCoordination":
                        schedule.crashEndsCoordination = true;
                        break;
                    case "entryWeights":
                        schedule.entryWeights = parseFloats(tokens[1]);
                        break;
                    case "invalidateHomeWeight":
                        schedule.invalidateHomeWeight = Float.parseFloat(tokens[1]);
                        break;
                    case "fetchPhase":
                        schedule.fetchSeed = Long.parseLong(tokens[1]);
                        schedule.fetchChances = parseFloats(tokens[2]);
                        break;
                    case "levels":
                        levels = true;
                        {
                            schedule.levelsSeed = Long.parseLong(tokens[1]);
                            schedule.cutLevelWeights = parseFloats(tokens[2]);
                            schedule.fateWeights = parseFloats(tokens[3]);
                            Options defaults = new Options();
                            schedule.modeWeights = tokens.length > 4 ? parseFloats(tokens[4]) : defaults.modeWeights;
                            schedule.kindActivity = tokens.length > 5 ? parseFloats(tokens[5]) : defaults.kindActivity;
                            schedule.catchUpPreAccept = tokens.length > 6 ? parseFloats(tokens[6]) : defaults.catchUpPreAccept;
                            schedule.catchUpAccept = tokens.length > 7 ? parseFloats(tokens[7]) : defaults.catchUpAccept;
                            schedule.catchUpCommit = tokens.length > 8 ? parseFloats(tokens[8]) : defaults.catchUpCommit;
                            schedule.catchUpAux = tokens.length > 9 ? parseFloats(tokens[9]) : defaults.catchUpAux;
                            schedule.placeBeforeChance = tokens.length > 10 ? Float.parseFloat(tokens[10]) : defaults.placeBeforeChance;
                            schedule.insideLevelWeights = tokens.length > 11 ? parseFloats(tokens[11]) : defaults.insideLevelWeights;
                            schedule.suspectChance = tokens.length > 12 ? Float.parseFloat(tokens[12]) : 0f;
                            schedule.suspectWeights = tokens.length > 13 ? parseFloats(tokens[13]) : defaults.suspectWeights;
                        }
                        break;
                    case "replies":
                        schedule.replies = Replies.valueOf(tokens[1]);
                        schedule.replyLevelWeights = parseFloats(tokens[2]);
                        schedule.replyCatchUpWeights = parseFloats(tokens[3]);
                        break;
                    case "round":
                        schedule.roundGenes.put(tokens[1], RoundGenes.parse(tokens, 2));
                        break;
                    case "perShard":
                        schedule.levelsPerShardChance = Float.parseFloat(tokens[1]);
                        break;
                    case "anchorRules":
                        schedule.anchorUnrelatedChance = Float.parseFloat(tokens[1]);
                        schedule.anchorOtherChance = Float.parseFloat(tokens[2]);
                        schedule.recoveryYHeadWeights = parseFloats(tokens[3]);
                        break;
                    case "superseded":
                        schedule.supersededWeights = tokens[1].equals("-") ? null : parseFloats(tokens[1]);
                        schedule.suspectDeliverChance = Float.parseFloat(tokens[2]);
                        break;
                    case "preAcceptCuts":
                        schedule.preAcceptCutWeights = parseFloats(tokens[1]);
                        break;
                    case "txnIdSkew":
                        schedule.txnIdSkew = Integer.parseInt(tokens[1]);
                        break;
                    case "slowLevels":
                        schedule.slowLevelWeights = parseFloats(tokens[1]);
                        break;
                    case "timeoutDelays":
                        schedule.timeoutDelayWeights = parseFloats(tokens[1]);
                        break;
                    case "replyFates":
                        schedule.replyFateWeights = parseFloats(tokens[1]);
                        break;
                    case "late":
                        schedule.late = Late.SEQUENCE;
                        schedule.lateLengthWeights = parseFloats(tokens[1]);
                        schedule.lateHorizonPerFlow = Float.parseFloat(tokens[2]);
                        break;
                    case "placeCoord":
                        schedule.placeCoord = PlaceCoord.LOW;
                        schedule.recoveryCoordHeadWeight = Float.parseFloat(tokens[1]);
                        break;
                    case "restSuperseded":
                        schedule.restSupersededDrop = Float.parseFloat(tokens[1]);
                        break;
                    case "neitherHeads":
                        schedule.neitherHeadChances = parseFloats(tokens[1]);
                        break;
                    case "seqHeadRank":
                        schedule.seqHeadRank = true;
                        break;
                    case "neitherQuorum":
                        schedule.neitherQuorum = true;
                        break;
                    case "placeAway":
                        schedule.placeAwayFromCoords = true;
                        break;
                    case "homeCoord":
                        schedule.homeCoordChance = Float.parseFloat(tokens[1]);
                        break;
                    case "seqOlderFirst":
                        schedule.seqOlderFirst = Float.parseFloat(tokens[1]);
                        break;
                    case "deadCrash":
                        schedule.deadCrashAt = DeadCrash.valueOf(tokens[1].toUpperCase());
                        break;
                    case "waiter":
                        schedule.waiter = Waiter.valueOf(tokens[1].toUpperCase());
                        break;
                    case "seqClock":
                        schedule.seqClock = SeqClock.valueOf(tokens[1].toUpperCase());
                        break;
                    case "seqFate":
                        schedule.seqFate = SeqFate.valueOf(tokens[1].toUpperCase());
                        break;
                    case "idle":
                        schedule.idle = Idle.valueOf(tokens[1].toUpperCase());
                        break;
                    case "homeRuns":
                        schedule.homeRuns = HomeRuns.valueOf(tokens[1].toUpperCase());
                        if (schedule.homeRuns == HomeRuns.GENES)
                        {
                            schedule.homeRunChance = Float.parseFloat(tokens[2]);
                            schedule.homeRunSpread = Integer.parseInt(tokens[3]);
                            schedule.homeRunMax = Integer.parseInt(tokens[4]);
                            schedule.homeProtocolShare = Float.parseFloat(tokens[5]);
                            schedule.homePlaceWeights = parseFloats(tokens[6].replace('/', ','));
                        }
                        break;
                    case "catchUpOwn":
                        schedule.levelsCatchUpOwn = true;
                        break;
                    case "crashReplies":
                        schedule.crashReplyWeights = parseFloats(tokens[1]);
                        break;
                    case "crashReply":
                        schedule.crashReplyGenes.put(tokens[1], tokens[2]);
                        break;
                    case "pairTimestamps":
                        schedule.pairTimestampChance = Float.parseFloat(tokens[1]);
                        schedule.pairTimestampWeights = parseFloats(tokens[2]);
                        break;
                    case "heads":
                        schedule.cutHeadWeights = tokens[1].equals("-") ? null : parseFloats(tokens[1]);
                        schedule.catchUpHeadWeights = tokens[2].equals("-") ? null : parseFloats(tokens[2]);
                        break;
                    case "anchors":
                        schedule.recoveryAnchorWeights = parseFloats(tokens[1]);
                        schedule.coordinatorAnchorWeights = parseFloats(tokens[2]);
                        schedule.anchorAllChance = Float.parseFloat(tokens[3]);
                        break;
                    case "anchor":
                        schedule.anchorGenes.put(tokens[1], tokens[2]);
                        break;
                    case "faultAnchors": schedule.faultAnchorWeights = parseFloats(tokens[1]); break;
                    case "otherAnchors": schedule.otherAnchorWeights = parseFloats(tokens[1]); break;
                    case "recSameNode": schedule.recSameNodeChance = Float.parseFloat(tokens[1]); break;
                    case "fateModes": schedule.fateSharedShare = Float.parseFloat(tokens[1]); schedule.fateFinalShare = Float.parseFloat(tokens[2]); schedule.fateSplitShare = tokens.length > 3 ? Float.parseFloat(tokens[3]) : 0; break;
                    case "holds": schedule.holdChance = Float.parseFloat(tokens[1]); schedule.holdKindWeights = parseFloats(tokens[2]); schedule.holdAllChance = Float.parseFloat(tokens[3]);
                        for (int i = 4 ; i < tokens.length ; ++i)
                        {
                            if (tokens[i].startsWith("release=")) schedule.holdReleaseWeights = parseFloats(tokens[i].substring(8));
                            else if (tokens[i].startsWith("inv=")) schedule.holdInvalidationChance = Float.parseFloat(tokens[i].substring(4));
                            else throw new IllegalArgumentException("holds: " + tokens[i]);
                        }
                        break;
                    case "relations": schedule.relationWeights = parseFloats(tokens[1]); schedule.relFocusChance = Float.parseFloat(tokens[2]); schedule.relContrast = Float.parseFloat(tokens[3]); schedule.relVersion = tokens.length > 4 ? Integer.parseInt(tokens[4]) : 1; schedule.relPartnerNoCrash = false; schedule.relQuiesceHolds = QuiesceHolds.OLDEST;
                        for (int i = 5 ; i < tokens.length ; ++i)
                        {
                            if (tokens[i].equals("noPartnerCrash")) schedule.relPartnerNoCrash = true;
                            else if (tokens[i].startsWith("quiesce=")) schedule.relQuiesceHolds = QuiesceHolds.valueOf(tokens[i].substring("quiesce=".length()));
                        }
                        break;
                    case "relation": schedule.relationGenes.put(tokens[1] + ':' + tokens[2], String.join(" ", java.util.Arrays.copyOfRange(tokens, 3, tokens.length))); break;
                    case "otherCoordAnchors": schedule.anchorOtherCoordChance = Float.parseFloat(tokens[1]); schedule.otherCoordAnchorWeights = parseFloats(tokens[2]); break;
                    case "fetchAnchors": schedule.fetchPhaseWeights = parseFloats(tokens[1]); break;
                    case "suspect":
                        schedule.suspectGenes.put(tokens[1], tokens[2]);
                        break;
                    case "sources":
                        schedule.sources = SourceChoice.valueOf(tokens[1]);
                        schedule.sourcesSeed = Long.parseLong(tokens[2]);
                        schedule.fetchSourceWeights = parseFloats(tokens[3]);
                        schedule.readSourceWeights = parseFloats(tokens[4]);
                        schedule.awaitSourceWeights = parseFloats(tokens[5]);
                        break;
                }
            }
            catch (RuntimeException e)
            {
                throw new IllegalArgumentException("Invalid schedule line " + lineNo + " '" + line + "': " + e.getMessage(), e);
            }
        }
        if (!generation)
            throw new IllegalArgumentException("an empty schedule text");
        if (!levels || schedule.recoveryAnchorWeights == null || schedule.fetchChances == null || schedule.crashReplyWeights == null)
            throw new IllegalArgumentException("a schedule text needs its levels, anchors, fetchPhase and crashReplies lines");
        return schedule;
    }

    private static FlowGenes parseFlow(String[] tokens)
    {
        String label = tokens[1];
        int dot = label.indexOf('.');
        if (!label.startsWith("T") || dot < 0) throw new IllegalArgumentException("bad flow label " + label);
        int op = Integer.parseInt(label.substring(1, dot));
        String rest = label.substring(dot + 1);
        FlowType type;
        int index = 0;
        if (rest.equals("COORD")) type = FlowType.COORD;
        else if (rest.startsWith("WAITING")) { type = FlowType.WAITING; index = rest.length() == 7 ? 1 : Integer.parseInt(rest.substring(7)); }
        else if (rest.startsWith("REC")) { type = FlowType.REC; index = Integer.parseInt(rest.substring(3)); }
        else throw new IllegalArgumentException("bad flow label " + label);
        FlowGenes flow = new FlowGenes(op, type, index, type == FlowType.WAITING ? 0 : Slot.values().length);
        for (int i = 2 ; i < tokens.length ; ++i)
        {
            String key = key(tokens[i]), value = value(tokens[i]);
            switch (key)
            {
                default: throw new IllegalArgumentException("unknown " + key);
                case "node": flow.node = Integer.parseInt(value); break;
                case "entryPoint": flow.entryPoint = Entry.valueOf(value); break;
                case "entry": flow.entryDraw = Float.parseFloat(value); break;
                case "shard": flow.shardIndex = Integer.parseInt(value); break;
                case "crashNode": flow.crashNode = true; flow.crashHeal = value.isEmpty() ? Double.NaN : Double.parseDouble(value); break;
                case "place":
                {
                    int colon = value.indexOf(':');
                    flow.place = Roles.PLACEMENT.parse(value.substring(0, colon));
                    flow.placeIndex = Integer.parseInt(value.substring(colon + 1));
                    break;
                }
                case "crash": flow.crashAfter = Integer.parseInt(value); break;
            }
        }
        return flow;
    }

    private static FaultGenes parseFault(String[] tokens)
    {
        FaultGenes fault = new FaultGenes();
        fault.target = Roles.FAULT_TARGETS.parse(tokens[1]);
        fault.recovery = 1;
        for (int i = 2 ; i < tokens.length ; ++i)
        {
            String key = key(tokens[i]), value = value(tokens[i]);
            switch (key)
            {
                default: throw new IllegalArgumentException("unknown " + key);
                case "index": case "op": case "id": fault.index = Integer.parseInt(value); break;
                case "slot": fault.slot = slotIndex(value); break;
                case "late": fault.late = true; break;
                case "early": fault.late = false; break;
                case "recipient": fault.recipient = Integer.parseInt(value); break;
                case "recovery": fault.recovery = Integer.parseInt(value); break;
                case "heal": fault.heal = Double.parseDouble(value); break;
            }
        }
        return fault;
    }

    private static String key(String token)
    {
        int eq = token.indexOf('=');
        return eq < 0 ? token : token.substring(0, eq);
    }

    private static String value(String token)
    {
        int eq = token.indexOf('=');
        return eq < 0 ? "" : token.substring(eq + 1);
    }

    private static void parseIds(String value, java.util.Set<Integer> into)
    {
        for (String id : value.split(","))
            if (!id.isEmpty()) into.add(Integer.parseInt(id));
    }

    static String ids(java.util.Collection<Integer> ids)
    {
        StringBuilder sb = new StringBuilder();
        for (int id : ids)
        {
            if (sb.length() > 0) sb.append(',');
            sb.append(id);
        }
        return sb.toString();
    }

    /** a position, exactly (so that the text form parses to the same schedule) */
    static String fmt(double d)
    {
        return Double.toString(d);
    }

    /**
     * @return a deep copy of the schedule (e.g. to transform it, see {@link Relaxation})
     */
    void relationsFrom(Options options)
    {
        float[] all = { options.relLateBlindDecided, options.relLateBlindAccepted, options.relEarlyAboveDep,
                        options.relEarlyAboveBlindDecides, options.relEarlyCommittedBlind, options.relBridge, options.relPrivilegedBlind };
        // (the text keeps R55's three weights unless a later one is positive)
        int n = 3;
        boolean any = false;
        for (int i = 0 ; i < all.length ; ++i) { any |= all[i] > 0; if (all[i] > 0) n = Math.max(n, i + 1); }
        relationWeights = any ? java.util.Arrays.copyOf(all, n) : null;
        relFocusChance = any ? options.relFocusChance : 0;
        relContrast = any ? options.relContrast : 0;
        relVersion = any ? options.relVersion : 1;
        relPartnerNoCrash = any && options.relPartnerNoCrash;
        relQuiesceHolds = any ? options.relQuiesceHolds : QuiesceHolds.OLDEST;
    }

    public Schedule copy()
    {
        return parse(toText());
    }
}
